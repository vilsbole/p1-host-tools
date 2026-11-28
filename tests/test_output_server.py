import socket
import threading
import time

import pytest

from p1_runner.output_server import OutputServer


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def _wait(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return False


def _recv_exactly(sock, n, timeout=5.0):
    sock.settimeout(timeout)
    data = b''
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            break
        data += chunk
    return data


def _join_within(server, timeout):
    joiner = threading.Thread(target=server.join, daemon=True)
    joiner.start()
    joiner.join(timeout)
    return not joiner.is_alive()


@pytest.fixture
def server():
    address = ('127.0.0.1', _free_port())
    server = OutputServer(tcp_address=address)
    server.start()
    clients = []

    def connect():
        client = socket.create_connection(address, timeout=5)
        clients.append(client)
        assert _wait(lambda: len(server.tcp_clients) >= len(clients))
        return client

    server.connect = connect
    yield server
    server.stop()
    for client in clients:
        client.close()
    _join_within(server, 5)


def test_stop_returns_with_a_silent_client_connected(server):
    server.connect()  # a reader that never sends, such as an NMEA consumer
    server.stop()
    assert _join_within(server, 2.0)


def test_a_second_client_is_served_while_the_first_is_silent(server):
    first = server.connect()
    second = server.connect()
    server.send(b'$GPGGA\r\n')
    assert _recv_exactly(first, 8) == b'$GPGGA\r\n'
    assert _recv_exactly(second, 8) == b'$GPGGA\r\n'


def test_data_from_every_client_reaches_the_callback(server):
    received = []
    server.register_incoming_data_callback(received.append)
    first = server.connect()
    second = server.connect()
    first.sendall(b'one')
    second.sendall(b'two')
    first.sendall(b'three')
    assert _wait(lambda: len(b''.join(received)) == len(b'onetwothree'))
    assert sorted(b''.join(received)) == sorted(b'onetwothree')  # chunks from two clients may interleave


def test_an_error_in_the_callback_does_not_end_the_relay(server):
    def fail(data):
        raise OSError('the receiver went away')

    server.register_incoming_data_callback(fail)
    writer = server.connect()
    writer.sendall(b'cmd')
    time.sleep(0.3)
    reader = server.connect()  # still accepted, so the TCP thread is alive
    server.send(b'y')
    assert _recv_exactly(reader, 1) == b'y'


def test_a_client_that_closes_is_dropped(server):
    leaving = server.connect()
    staying = server.connect()
    leaving.close()
    assert _wait(lambda: len(server.tcp_clients) == 1)
    server.send(b'x')
    assert _recv_exactly(staying, 1) == b'x'


def test_a_client_that_stops_reading_is_dropped_and_send_returns(server):
    stuck = server.connect()
    stuck.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    reader = server.connect()
    chunk = b'x' * 65536
    deadline = time.monotonic() + 20
    while len(server.tcp_clients) == 2 and time.monotonic() < deadline:
        server.send(chunk)  # fills the stuck client's buffers; each sendall() is bounded by the socket timeout
        reader.settimeout(5)
        got = 0
        while got < len(chunk):
            data = reader.recv(len(chunk) - got)
            assert data, 'the server dropped the client that reads'
            got += len(data)
    assert list(server.tcp_clients) == [reader.getsockname()]  # the server keys clients by their address
    server.stop()
    assert _join_within(server, 2.0)


def test_the_port_binds_again_right_after_a_stop_with_a_client_connected():
    address = ('127.0.0.1', _free_port())
    first = OutputServer(tcp_address=address)
    first.start()
    client = socket.create_connection(address, timeout=5)
    assert _wait(lambda: len(first.tcp_clients) == 1)
    first.stop()
    assert _join_within(first, 2.0)
    client.settimeout(5)
    assert client.recv(1) == b''  # the server end closed first, so it is the one in TIME_WAIT
    client.close()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as plain, pytest.raises(OSError):
        plain.bind(address)  # without SO_REUSEADDR the port is still taken

    second = OutputServer(tcp_address=address)
    try:
        second.start()
    finally:
        second.stop()
        _join_within(second, 2.0)
