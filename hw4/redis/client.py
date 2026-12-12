import socket


class RedisError(Exception):
    pass


class Redis:
    def __init__(self, host="redis", port=6379, timeout=5):
        self.socket = socket.create_connection((host, port), timeout=timeout)
        self.reader = self.socket.makefile("rb")

    def close(self):
        self.reader.close()
        self.socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def command(self, *args):
        encoded = [arg if isinstance(arg, bytes) else str(arg).encode() for arg in args]
        payload = [f"*{len(encoded)}\r\n".encode()]
        for arg in encoded:
            payload.extend((f"${len(arg)}\r\n".encode(), arg, b"\r\n"))

        self.socket.sendall(b"".join(payload))
        return self._read()

    def _read(self):
        line = self.reader.readline()
        if not line or not line.endswith(b"\r\n"):
            raise RedisError("Redis closed connection or sent incomplete response")

        prefix, value = line[:1], line[1:-2]

        if prefix == b"+":
            return value.decode()
        if prefix == b"-":
            raise RedisError(value.decode())
        if prefix == b":":
            return int(value)

        if prefix == b"$":
            size = int(value)
            if size == -1:
                return None

            body = self.reader.read(size + 2)
            if len(body) != size + 2 or not body.endswith(b"\r\n"):
                raise RedisError("incomplete bulk response")

            return body[:-2].decode()

        if prefix == b"*":
            size = int(value)
            return None if size == -1 else [self._read() for _ in range(size)]

        raise RedisError("unsupported response prefix")
