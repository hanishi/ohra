"""Apache Pekko's WorkPullingDocExample, run: five jobs for two converters, each converted once."""

from image_converter import Convert, ConversionJob, image_converter, image_work_manager
from ohra.testkit import ActorTestKit, TestProbe


async def test_every_job_is_converted_once(testkit: ActorTestKit):
    converted: TestProbe[ConversionJob] = testkit.create_test_probe()
    testkit.spawn(image_converter(converted.ref))
    testkit.spawn(image_converter(converted.ref))
    manager = testkit.spawn(image_work_manager())

    images = [bytes([n]) for n in range(5)]
    for image in images:
        manager.tell(Convert("png", "jpeg", image))

    jobs = await converted.receive_messages(5)
    assert sorted(job.image for job in jobs) == images
    assert len({job.result_id for job in jobs}) == 5
    await converted.expect_no_message()
