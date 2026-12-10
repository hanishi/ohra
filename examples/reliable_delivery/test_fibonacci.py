"""Apache Pekko's PointToPointDocExample, run: every number reaches the consumer once, in order."""

from fibonacci import FibonacciNumber, guardian
from ohra.testkit import ActorTestKit, TestProbe


async def test_every_number_is_processed_once_in_order(testkit: ActorTestKit):
    processed: TestProbe[FibonacciNumber] = testkit.create_test_probe()
    testkit.spawn(guardian(processed.ref))

    numbers = await processed.receive_messages(1001)
    a, b = 0, 1
    for n, number in enumerate(numbers):
        assert number == FibonacciNumber(n, a)
        a, b = b, a + b
