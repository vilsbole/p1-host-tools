import asyncio
import os
import selectors
import socket
import threading
import time
import traceback
from threading import Event, Thread

from . import trace as logging
from .eos_message import WebsocketHeader

try:
    import websockets
except ImportError:
    websockets = None


class WebSocketServerThread(Thread):
    logger = logging.getLogger('point_one.p1_runner.websocket')

    def __init__(self, websocket_address, legacy_nmea=False):
        Thread.__init__(self)
        self.loop = None
        self.started = Event()
        self.queues = []
        self.exit = None
        self.websocket_address = websocket_address
        self.legacy_nmea = legacy_nmea
        self.incoming_data_callback = None

    async def _handle_ws_connection(self, connection):
        queue = asyncio.Queue()
        self.queues.append(queue)
        path = connection.path
        self.logger.debug('Websocket got connection from %s.' % repr(path))
        while True:
            data = await queue.get()
            if self.exit.done() or data is None:
                break
            else:
                if self.legacy_nmea:
                    data = WebsocketHeader().pack(return_buffer=True) + data.strip()

                try:
                    await connection.send(data)
                except:
                    break

            if self.incoming_data_callback is not None:
                async for message in connection:
                    await self.incoming_data_callback(message)

        self.queues.remove(queue)
        self.logger.debug('Websocket done with %s.' % repr(path))

    async def _run_server(self):
        self.logger.debug('Websocket server running.')
        async with websockets.serve(self._handle_ws_connection, host=self.websocket_address[0],
                                    port=self.websocket_address[1]):
            self.logger.debug('Waiting for stop request.')
            await self.exit
        self.logger.debug('Websocket server exited.')

    def run(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.exit = asyncio.Future()
        # Notify other threads that the loop is up and running.
        self.loop.call_soon(self.started.set)
        self.loop.run_until_complete(self._run_server())

    def stop(self):
        # Trigger _run_server to complete.
        self.logger.debug('Sending stop request to thread.')
        self.loop.call_soon_threadsafe(self.exit.set_result, 'exit')
        # Close out any active _handle_ws_connection calls.
        self.logger.debug('Sending close request to all connections.')
        self.send(None)

    async def _send(self, data):
        if data is not None and len(self.queues) > 0:
            self.logger.trace('Sending %d bytes to %d clients.' %
                              (len(data), len(self.queues)))
        for q in self.queues:
            q.put_nowait(data)

    def send(self, data):
        # Check to make sure the loop is up and running.
        self.started.wait()
        asyncio.run_coroutine_threadsafe(self._send(data), loop=self.loop)

    def register_incoming_data_callback(self, callback):
        self.incoming_data_callback = callback


class OutputServer(object):
    logger = logging.getLogger('point_one.p1_runner.output')

    def __init__(self, tcp_address=None, websocket_address=None, legacy_nmea=False):
        self.is_open = False

        self.tcp_address = tcp_address
        self.tcp_socket = None
        self.tcp_thread = None
        self.tcp_lock = threading.Lock()
        self.tcp_clients = {}
        self.tcp_retired = []  # clients send() gave up on, for the TCP thread to close
        self.incoming_data_callback = None

        self.ws_address = websocket_address
        self.ws_server = None
        self.legacy_nmea = legacy_nmea

    def start(self):
        if self.tcp_address is not None:
            self.logger.debug('Listening for incoming TCP connections on tcp://%s:%d.' %
                              (self.tcp_address[0], self.tcp_address[1]))
            self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            if os.name != 'nt':
                # A restart must not wait out the TIME_WAIT of the previous process's client connections. On Windows
                # the option would let another process bind the port while this one listens.
                self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.tcp_socket.settimeout(0.5)
            self.tcp_socket.bind(self.tcp_address)
            self.tcp_socket.listen()

            self.tcp_thread = threading.Thread(
                name='quectel_tcp', target=self._run_tcp)

        if self.ws_address is not None:
            if websockets is None:
                self.logger.error('Websocket support not available.')
            else:
                self.logger.debug('Listening for incoming websocket connections on ws://%s:%d.' %
                                  (self.ws_address[0], self.ws_address[1]))
                self.ws_server = WebSocketServerThread(self.ws_address, legacy_nmea=self.legacy_nmea)
                self.ws_server.start()

        if self.tcp_thread is not None:
            self.is_open = True
            self.tcp_thread.start()

    def stop(self):
        # The TCP thread owns its sockets and closes them within one select() timeout.
        self.is_open = False

        if self.ws_server is not None:
            self.logger.debug('Closing websocket server.')
            self.ws_server.stop()

    def join(self):
        if self.tcp_thread is not None:
            self.logger.debug('Joining TCP thread.')
            self.tcp_thread.join()
        if self.ws_server is not None:
            self.logger.debug('Joining websocket thread.')
            self.ws_server.join()
        self.logger.debug('Finished.')

    def send(self, data):
        if not isinstance(data, (bytes, bytearray)):
            data = data.encode('ISO-8859-1')

        if self.ws_server is not None:
            self.ws_server.send(data)

        with self.tcp_lock:
            if len(self.tcp_clients) > 0:
                self.logger.trace('Sending %d bytes to %d TCP clients.' % (
                    len(data), len(self.tcp_clients)))
                closed = []
                for addr, client in self.tcp_clients.items():
                    try:
                        client.sendall(data)
                    except Exception as e:
                        self.logger.debug(
                            'Client socket tcp://%s:%d closed. [%s]' % (addr[0], addr[1], repr(e)))
                        closed.append(addr)
                        continue

                for addr in closed:
                    self.tcp_retired.append(self.tcp_clients.pop(addr))

    def _run_tcp(self):
        selector = selectors.DefaultSelector()
        selector.register(self.tcp_socket, selectors.EVENT_READ)
        try:
            while self.is_open:
                self._close_retired(selector)
                for key, _ in selector.select(timeout=0.5):
                    try:
                        if key.fileobj is self.tcp_socket:
                            self._accept(selector)
                        else:
                            self._receive(selector, key.fileobj, key.data)
                    except Exception:
                        # Such as EMFILE on accept() or a failed write in the data callback: one client's error must
                        # not end the relay for every reader while the process keeps running.
                        self.logger.error('Unexpected error from TCP socket:\r%s' % traceback.format_exc())
                        time.sleep(0.1)
        except Exception:
            self.logger.error('Unexpected error from TCP socket:\r%s' % traceback.format_exc())
        finally:
            with self.tcp_lock:
                clients = list(self.tcp_clients.values()) + self.tcp_retired
                self.tcp_clients = {}
                self.tcp_retired = []
            for client in clients:
                client.close()
            self.tcp_socket.close()
            selector.close()
            self.logger.debug('TCP thread finished.')

    def _accept(self, selector):
        try:
            client, addr = self.tcp_socket.accept()
        except (socket.timeout, BlockingIOError, ConnectionAbortedError):
            return
        self.logger.debug('New output connection from tcp://%s:%d.' % (addr[0], addr[1]))
        # Bounds sendall() in send(): a client that stops reading is dropped instead of blocking the caller.
        client.settimeout(1.0)
        selector.register(client, selectors.EVENT_READ, addr)
        with self.tcp_lock:
            self.tcp_clients[addr] = client

    def _receive(self, selector, client, addr):
        try:
            data = client.recv(1024)
        except (socket.timeout, BlockingIOError):
            return
        except OSError:
            data = b''
        if data:
            if self.incoming_data_callback is not None:
                self.incoming_data_callback(data)
            return
        self.logger.info('Output client tcp://%s:%d disconnected.' % (addr[0], addr[1]))
        with self.tcp_lock:
            if self.tcp_clients.get(addr) is client:
                del self.tcp_clients[addr]
            elif client in self.tcp_retired:
                self.tcp_retired.remove(client)
        selector.unregister(client)
        client.close()

    def _close_retired(self, selector):
        with self.tcp_lock:
            retired = self.tcp_retired
            self.tcp_retired = []
        for client in retired:
            selector.unregister(client)
            client.close()

    def register_incoming_data_callback(self, callback):
        if self.tcp_thread is not None:
            self.incoming_data_callback = callback

        if self.ws_server is not None:
            self.ws_server.register_incoming_data_callback(callback)
