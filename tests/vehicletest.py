import sys
import unittest

try:
    import numpy  # noqa: F401
    import gi
    gi.require_version('Gst', '1.0')
    gi.require_version('GstApp', '1.0')
    from gi.repository import Gst, GstApp  # noqa: F401
    HAVE_VIDEO = True
except (ImportError, ValueError):
    HAVE_VIDEO = False

from proton.reactor import Container

from py5gmeta.activemq.amqp import VideoReceiver


@unittest.skipUnless(HAVE_VIDEO, "GStreamer/numpy not installed (pip install '.[gi,viz]')")
class VideoSenderTestCase(unittest.TestCase):
    def test_send_video(self):
        Gst.init(sys.argv[1:])
        pipeline = Gst.parse_launch(
            'appsrc caps="video/x-h264, stream-format=byte-stream, alignment=au" name=appsrc '
            '! h264parse config-interval=-1 ! decodebin ! videoconvert ! fakesink'
        )
        appsrc = pipeline.get_by_name("appsrc")
        appsrc.set_property("format", Gst.Format.TIME)
        appsrc.set_property("block", True)

        ret = pipeline.set_state(Gst.State.PLAYING)
        if ret == Gst.StateChangeReturn.FAILURE:
            self.skipTest("Unable to set the pipeline to the playing state")

        try:
            # VideoReceiver now takes the appsrc explicitly (no caller globals).
            Container(VideoReceiver("", appsrc=appsrc)).run()
        finally:
            pipeline.set_state(Gst.State.NULL)


if __name__ == '__main__':
    unittest.main()
