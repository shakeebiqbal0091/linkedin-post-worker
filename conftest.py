import ipaddress
import socket


class NetworkAccessDisabledError(RuntimeError):
    pass


def _is_loopback(address):
    host = address[0] if isinstance(address, tuple) else address
    if host is None:
        return False
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return str(host).lower() in {"localhost", "localhost.localdomain"}


def _guard_network_method(original, address_from_args):
    def guarded(*args, **kwargs):
        if _is_loopback(address_from_args(args)):
            return original(*args, **kwargs)
        raise NetworkAccessDisabledError(
            "External network access is disabled during pytest; use mocked transports."
        )

    return guarded


_SOCKET_METHODS = (
    (socket.socket, "connect", lambda args: args[1]),
    (socket.socket, "connect_ex", lambda args: args[1]),
    (socket.socket, "sendto", lambda args: args[-1]),
    (socket, "create_connection", lambda args: args[0]),
    (socket, "getaddrinfo", lambda args: args[0]),
    (socket, "gethostbyname", lambda args: args[0]),
    (socket, "gethostbyname_ex", lambda args: args[0]),
)
_ORIGINAL_SOCKET_METHODS = {}


def pytest_configure(config):
    for owner, name, address_from_args in _SOCKET_METHODS:
        original = getattr(owner, name)
        _ORIGINAL_SOCKET_METHODS[(owner, name)] = original
        setattr(owner, name, _guard_network_method(original, address_from_args))


def pytest_unconfigure(config):
    for (owner, name), original in _ORIGINAL_SOCKET_METHODS.items():
        setattr(owner, name, original)
    _ORIGINAL_SOCKET_METHODS.clear()
