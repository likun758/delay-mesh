# Rules for delaymesh-timewheel

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, section 7](../docs/init/03-technical-design.md#7-时间轮), the details in the [spec of iteration 06](../docs/specs/m1-core/06-timewheel.md).

- **Move the horizon first, then scan.** `add` removes the former registration before it reads the horizon. In any other order, a message that is submitted during a load can get lost.
- Each registration is an object of its own. Only who removes exactly this object from the table may trigger the message. Never rely on cancelling a timer: it may be starting already.
- A load never replaces a registration, and the reconciliation only removes the one it has compared: the one in memory may be a retry that was planned after the storage was read.
- After changing the table, check whether the time wheel has been stopped.
- The timer thread and `add` never use the storage. Everything that does is a job of `JobRunner`.
- Never call the handler, the metrics, the storage or the pool while holding a lock.
- A handler must not use interruptible calls in `onDue`: `HashedWheelTimer.stop()` may interrupt the timer thread while it runs.
- Memory holds only the `messageId` and `nextAttemptAt` of a message.
- All delays go through `TimerBackend`, whose types do not mention Netty. Whether something is due is decided by the `Clock`.
- Threads are named `dm-tw-timer-*` and `dm-tw-worker-*`.
- Tests use `Fixture`, which moves the time by hand. Only the tests of `NettyTimerBackend` and of closing use real threads that wait.
