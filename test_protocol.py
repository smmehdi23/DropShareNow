import socket
import unittest

from dsnp import Connection, HEADER, MessageType


class ProtocolTests(unittest.TestCase):
    def test_header_round_trip(self):
        left, right = socket.socketpair()
        sender = Connection(left)
        receiver = Connection(right)
        try:
            sender.send(MessageType.DATA, b"abc", 7)
            message = receiver.receive()
            self.assertIs(message.message_type, MessageType.DATA)
            self.assertEqual(message.sequence, 7)
            self.assertEqual(message.payload, b"abc")
            self.assertEqual(HEADER.size, 10)
        finally:
            sender.close()
            receiver.close()


if __name__ == "__main__":
    unittest.main()
