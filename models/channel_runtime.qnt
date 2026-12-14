// Constrains: include/lazyflow/channel.hpp, include/lazyflow/cancel.hpp, src/runtime.cpp
// Models bounded async channel send/recv/close/cancel handoffs across 3 participants
// (2 producers, 1 consumer) to catch lost wakeups, capacity violations, and close races.
module channel_runtime {
  pure val CAPACITY = 2
  pure val PRODUCERS = Set("p1", "p2")
  pure val CONSUMERS = Set("c1")

  // Participant states: "idle", "wait_send", "wait_recv", "ready"
  var p_state: str -> str
  var c_state: str -> str
  var buf_len: int
  var closed: bool
  var cancelled: bool
  var sent_ok: int
  var recv_ok: int

  action init = all {
    p_state' = PRODUCERS.mapBy(_ => "idle"),
    c_state' = CONSUMERS.mapBy(_ => "idle"),
    buf_len' = 0,
    closed' = false,
    cancelled' = false,
    sent_ok' = 0,
    recv_ok' = 0,
  }

  // Producer attempts to send under the channel mutex.
  action try_send(p: str): bool = all {
    p_state.get(p) == "idle",
    if (closed or cancelled) {
      all {
        p_state' = p_state,
        c_state' = c_state,
        buf_len' = buf_len,
        closed' = closed,
        cancelled' = cancelled,
        sent_ok' = sent_ok,
        recv_ok' = recv_ok,
      }
    } else if (c_state.get("c1") == "wait_recv") {
      // Direct handoff to waiting consumer.
      all {
        p_state' = p_state,
        c_state' = c_state.set("c1", "ready"),
        buf_len' = buf_len,
        closed' = closed,
        cancelled' = cancelled,
        sent_ok' = sent_ok + 1,
        recv_ok' = recv_ok + 1,
      }
    } else if (buf_len < CAPACITY) {
      all {
        p_state' = p_state,
        c_state' = c_state,
        buf_len' = buf_len + 1,
        closed' = closed,
        cancelled' = cancelled,
        sent_ok' = sent_ok + 1,
        recv_ok' = recv_ok,
      }
    } else {
      all {
        p_state' = p_state.set(p, "wait_send"),
        c_state' = c_state,
        buf_len' = buf_len,
        closed' = closed,
        cancelled' = cancelled,
        sent_ok' = sent_ok,
        recv_ok' = recv_ok,
      }
    }
  }

  // Consumer attempts to receive under the channel mutex.
  action try_recv(c: str): bool = all {
    c_state.get(c) == "idle",
    if (buf_len > 0) {
      val waiting_p = PRODUCERS.filter(p => p_state.get(p) == "wait_send")
      if (waiting_p.size() > 0) {
        nondet p = waiting_p.oneOf()
        // Pop one item, wake one waiting sender whose item takes the freed slot.
        all {
          p_state' = p_state.set(p, "ready"),
          c_state' = c_state,
          buf_len' = buf_len,
          closed' = closed,
          cancelled' = cancelled,
          sent_ok' = sent_ok + 1,
          recv_ok' = recv_ok + 1,
        }
      } else {
        all {
          p_state' = p_state,
          c_state' = c_state,
          buf_len' = buf_len - 1,
          closed' = closed,
          cancelled' = cancelled,
          sent_ok' = sent_ok,
          recv_ok' = recv_ok + 1,
        }
      }
    } else if (closed or cancelled) {
      all {
        p_state' = p_state,
        c_state' = c_state,
        buf_len' = buf_len,
        closed' = closed,
        cancelled' = cancelled,
        sent_ok' = sent_ok,
        recv_ok' = recv_ok,
      }
    } else {
      all {
        p_state' = p_state,
        c_state' = c_state.set(c, "wait_recv"),
        buf_len' = buf_len,
        closed' = closed,
        cancelled' = cancelled,
        sent_ok' = sent_ok,
        recv_ok' = recv_ok,
      }
    }
  }

  // Close wakes all waiting senders and receivers.
  action close_chan: bool = all {
    not(closed),
    closed' = true,
    cancelled' = cancelled,
    p_state' = PRODUCERS.mapBy(p => if (p_state.get(p) == "wait_send") "ready" else p_state.get(p)),
    c_state' = CONSUMERS.mapBy(c => if (c_state.get(c) == "wait_recv") "ready" else c_state.get(c)),
    buf_len' = buf_len,
    sent_ok' = sent_ok,
    recv_ok' = recv_ok,
  }

  // Cancel wakes all waiting senders and receivers.
  action cancel_chan: bool = all {
    not(cancelled),
    cancelled' = true,
    closed' = closed,
    p_state' = PRODUCERS.mapBy(p => if (p_state.get(p) == "wait_send") "ready" else p_state.get(p)),
    c_state' = CONSUMERS.mapBy(c => if (c_state.get(c) == "wait_recv") "ready" else c_state.get(c)),
    buf_len' = buf_len,
    sent_ok' = sent_ok,
    recv_ok' = recv_ok,
  }

  // Runtime resumes a ready coroutine back to idle.
  action resume_producer(p: str): bool = all {
    p_state.get(p) == "ready",
    p_state' = p_state.set(p, "idle"),
    c_state' = c_state,
    buf_len' = buf_len,
    closed' = closed,
    cancelled' = cancelled,
    sent_ok' = sent_ok,
    recv_ok' = recv_ok,
  }

  action resume_consumer(c: str): bool = all {
    c_state.get(c) == "ready",
    p_state' = p_state,
    c_state' = c_state.set(c, "idle"),
    buf_len' = buf_len,
    closed' = closed,
    cancelled' = cancelled,
    sent_ok' = sent_ok,
    recv_ok' = recv_ok,
  }

  action step = any {
    nondet p = PRODUCERS.oneOf() { try_send(p) },
    nondet c = CONSUMERS.oneOf() { try_recv(c) },
    nondet p = PRODUCERS.oneOf() { resume_producer(p) },
    nondet c = CONSUMERS.oneOf() { resume_consumer(c) },
    close_chan,
    cancel_chan,
  }

  val boundedBuffer = buf_len >= 0 and buf_len <= CAPACITY

  val noWaitingReceiverWithItems =
    not(buf_len > 0 and CONSUMERS.exists(c => c_state.get(c) == "wait_recv"))

  val noWaitingSenderWithSpace =
    not(buf_len < CAPACITY and PRODUCERS.exists(p => p_state.get(p) == "wait_send"))

  val closedOrCancelledHasNoWaiters =
    (closed or cancelled) implies (
      not(PRODUCERS.exists(p => p_state.get(p) == "wait_send")) and
      not(CONSUMERS.exists(c => c_state.get(c) == "wait_recv"))
    )

  val conservation = sent_ok == recv_ok + buf_len

  val allInvariants =
    boundedBuffer and
    noWaitingReceiverWithItems and
    noWaitingSenderWithSpace and
    closedOrCancelledHasNoWaiters and
    conservation
}
