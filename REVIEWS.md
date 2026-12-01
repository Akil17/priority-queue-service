# Review record

I put the code through four AI reviews, in three rounds. This file lists what each round found, what changed, and the test that now covers it. Test names are in `tests/`; commits are short hashes in this repo.

No round found a message lost or corrupted. The two most serious findings were timing bugs in round 3.

## Round 1: a separate AI reviewer, given only the brief and the code

Fixed in commit `42d01fa`.

| Finding | Fix | Test |
|---|---|---|
| A second waiting consumer slept through a lease running out | A new lease wakes waiters (reworked again in round 3) | `test_second_waiter_gets_the_redelivery_when_the_lease_runs_out` |
| Whether a message was dead-lettered or expired depended on when the next call came | A timeout is judged at the lease deadline | `test_timeout_outcome_does_not_depend_on_when_anyone_looks` |
| `dead_letters()` skipped the timeout check | It applies due timeouts first, like every other call | `test_dead_letters_applies_due_timeouts_itself` |
| Some HTTP inputs got 500 instead of 400 | Setting names that clash with parameters, text that is not valid Unicode and a non-ASCII `limit` are refused cleanly | `test_odd_inputs_get_400_not_500`, `test_setting_names_that_clash_with_parameters_are_rejected_cleanly`, `test_text_that_is_not_valid_unicode_is_rejected` |
| A chunked body broke the connection | Refused with 411 | `test_chunked_body_is_refused_and_the_connection_closed` |
| A client that gave up mid-wait was still handed the next message | A long poll waits in slices and stops when the client has hung up | `test_a_client_that_hangs_up_mid_wait_is_not_given_a_message` |

## Round 2: an AI review against the brief's grading points

It found nothing wrong in the queue logic. It found gaps around it. Fixed in commits `7814ed4`, `ff59341` and `4478c94`.

| Finding | Fix | Test or place |
|---|---|---|
| The README said lease deadlines in a log would survive a restart, but they are kept on a clock that restarts with the machine | README, Durability: "Clocks across a restart" | README |
| No size limit, so producers could fill memory | `max_messages`, `QueueFull`, HTTP 429 | `test_enqueue_at_the_limit_is_refused_and_counted` |
| No wait-time metric | `pq_wait_seconds` histogram | `test_wait_time_is_observed_at_the_first_delivery_only` |
| Choices made but not listed as assumptions | README, assumptions 7 to 9 | README |
| "Planted bugs" and "repeat runs" could not be checked by a reader | `tools/planted_bugs.py` and a test workflow on every push | `python3 -m tools.planted_bugs` |

## Round 3: two more AI reviews, which I ran in separate sessions

I reproduced the two timing bugs and every HTTP finding below before fixing them. The limits (bytes, payload ceiling, number of queues), the test gaps and the wording points I accepted on reading the code. One finding I could not reproduce, and it is marked.

### Queue logic

| Finding | Fix | Test |
|---|---|---|
| A new lease or TTL was timed from a clock reading taken before cleanup. With 100,000 timeouts to clear and a 10 ms lease, the dequeue took 126 ms and an immediate ack was refused | The clock is read again after cleanup, where a new deadline is made (`617b466`) | `test_a_lease_is_timed_from_after_housekeeping`, `test_a_ttl_is_timed_from_after_housekeeping` |
| A waiting consumer could sleep past a lease deadline when the one waiter that knew about it gave up first. Redelivery came at 0.93 s instead of about 0.41 s | A new lease that becomes the earliest deadline wakes every waiter (`b9d7343`) | `test_a_waiter_that_gives_up_early_does_not_hide_the_lease_deadline_from_the_others` |
| The size limit counted messages, not bytes: the defaults allowed about 244 GiB | `max_bytes`, and a ceiling on `max_payload_bytes` (`16df995`) | `test_enqueue_that_would_pass_the_byte_limit_is_refused_and_counted`, `test_max_payload_bytes_has_a_ceiling` |
| A late ack with the ID alone was accepted while another consumer held the message | The receipt is required on ack and nack (`c786e74`) | `test_ack_without_a_receipt_is_refused_and_changes_nothing`, `test_nack_without_a_receipt_is_refused_and_changes_nothing` |
| No limit on the number of queues | At most 1,000 (`dd6af5c`) | `test_creating_a_queue_past_the_cap_is_refused` |

### HTTP layer

| Finding | Fix | Test |
|---|---|---|
| Very large numbers and deeply nested JSON got 500 with a traceback (six cases) | Parse failures give 400, and the shared number checks refuse an integer too large to be a float (`54e0328`) | `test_hostile_numbers_get_4xx_not_500`, `test_deeply_nested_bodies_get_400_not_500` |
| Two `Content-Length` headers let a second request ride inside the first | Exactly one `Content-Length`, digits only; any `Transfer-Encoding` is refused; refused framing closes the connection (`800c615`) | `test_two_content_lengths_are_refused_and_nothing_is_smuggled`, `test_a_content_length_that_is_not_plain_digits_is_refused` |
| A header line the parser could not read had the same effect (found while fixing the row above) | A request whose headers did not parse cleanly is refused (`b70ad24`) | `test_a_header_line_that_does_not_parse_is_refused_and_nothing_is_smuggled` |
| A folded header line, or a lone CR inside a header line, had the same effect (found while fixing, and by an automated security check) | The raw header lines are checked before the parser is trusted (`be697f1`, `9f19fd4`) | `test_a_folded_header_is_refused_and_nothing_is_smuggled` |
| A body over the limit got a broken connection, not the documented 413 | The server reads and discards a refused body, within byte and time caps, so the client can read the answer (`247ead6`) | `test_a_body_over_the_limit_gets_its_413_even_when_the_client_sends_all_of_it`, `test_a_client_that_floods_is_cut_off_at_the_byte_cap` |
| Bytes payloads could be returned over HTTP but not sent | `"payload_encoding": "base64"` on enqueue (`0cc50b7`) | `test_binary_payload_round_trips_as_base64` |
| `max_payload_bytes` could be set above what the request-size cap can carry | A ceiling of 256 KiB (`16df995`) | `test_max_payload_bytes_cannot_be_set_above_the_ceiling` |
| About 1% of calls from clients opening a new connection per call stalled in connection setup | Listen backlog of 128 (`9e1fa84`) | `test_the_server_listens_with_a_backlog_of_128` |

### Tests and claims

| Finding | Fix | Test or place |
|---|---|---|
| The chunked-body test failed in about 2 of 26 full runs. Accepted from the AI reviewer's report; I could not reproduce it | Same fix as the refused-body row above, which removes the race | `test_a_big_chunked_body_still_gets_its_411` |
| No settings change in the random runs, and none under concurrency | Both added (`fc18b2d`) | `test_queue_matches_the_model`, `test_changing_settings_while_everything_runs_never_loses_or_double_settles_a_message` |
| The planted-bug script counted any failing test as a catch | Each bug names the test that must catch it (`1925754`) | `python3 -m tools.planted_bugs` |
| Memory-test thresholds were loose | Exact bounds with their derivation | `tests/test_memory.py` |
| No check that the Prometheus output is well formed | Added | `test_every_line_of_the_prometheus_output_is_well_formed` |
| "Nothing in the metrics path scans the queue" was too strong | Reworded: a read applies due timeouts and drops dead heap entries, each paid once per message | README, Metrics |
| The earlier review claims had no record a reader could check | This file | |
| The durability section did not say when a reply is sent | A reply waits for the flush and, once replicated, for a majority of copies; dequeue included | README, Durability |

## After round 3: consuming dead letters

Dead-letter workers (`dequeue_dead_letter`, `ack_dead_letter`, `nack_dead_letter`) were added after the rounds above, so those reviews did not cover them. An AI review in the session that built them found one gap.

| Finding | Fix | Test |
|---|---|---|
| Nothing limited how many dead letters workers could hold. With `max_dead_letters` at 2, a worker that took letters and never acked them held 50, and none were dropped | Workers hold at most `max_dead_letters` letters at once; at that limit a take returns nothing (`4aec623`) | `test_a_worker_that_takes_dead_letters_and_never_acks_holds_at_most_the_cap` |

## What the tests could not see

The two timing bugs in round 3 passed 447 tests, 300 random runs against a reference model and 12 planted bugs. The reason is the same for both: on a fake clock no time passes inside a call, and the wake-up tests did not include a waiter that leaves early. The test clock can now jump between two readings inside one call, and both cases are planted bugs that the suite must catch.
