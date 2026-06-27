import socket
from typing import Optional, List, Set, Dict

class MzCacheConnectionError(Exception):
    """Raised when communication with the C++ mzcache server fails."""
    pass

class MzCacheServerError(Exception):
    """Raised when the C++ mzcache server explicitly returns a protocol error."""
    pass


class MzCacheClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 6379, timeout: float = 5.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock: Optional[socket.socket] = None

    def connect(self) -> "MzCacheClient":
        """Establishes a persistent TCP connection to the C++ mzcache server."""
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.settimeout(self.timeout)
            self.sock.connect((self.host, self.port))
            return self
        except socket.error as e:
            raise MzCacheConnectionError(f"Could not connect to mzcache server at {self.host}:{self.port}") from e

    def disconnect(self) -> None:
        """Safely closes the connection."""
        if self.sock:
            try:
                self.sock.close()
            except socket.error:
                pass
            finally:
                self.sock = None

    def _send_and_receive(self, command: str) -> str:
        """Sends a raw command string and parses the immediate response."""
        if not self.sock:
            raise MzCacheConnectionError("Not connected to the server. Call .connect() first.")
            
        try:
            self.sock.sendall(command.encode('utf-8'))
            response_bytes = self.sock.recv(4096)
            if not response_bytes:
                raise MzCacheConnectionError("Server closed connection unexpectedly.")
                
            response = response_bytes.decode('utf-8').strip()
            
            if response.startswith("-ERR"):
                raise MzCacheServerError(response)
                
            return response
            
        except socket.timeout as e:
            raise MzCacheConnectionError("Server response timed out.") from e
        except socket.error as e:
            raise MzCacheConnectionError(f"Socket error: {e}") from e

    # --- Internal Protocol Parsing Helpers ---
    def _parse_string_response(self, response: str) -> Optional[str]:
        """Normalizes C++ null indicators (like $-1 or empty buffers) to Python None."""
        if response == "$-1" or response.lower() == "nil" or not response:
            return None
        return response

    def _parse_bool_response(self, response: str) -> bool:
        """Maps C++ boolean confirmations into explicit Python booleans."""
        if response in ("True", ":1", "+OK"):
            return True
        return False

    # =========================================================================
    # 1. STRING COMMANDS
    # =========================================================================

    def set(self, key: str, value: str) -> bool:
        """Stores a key-value string pair. Returns True if successful."""
        response = self._send_and_receive(f"SET {key} {value}")
        return self._parse_bool_response(response)

    def setnx(self, key: str, value: str) -> bool:
        """Stores key-value pair only if the key does not exist."""
        response = self._send_and_receive(f"SETNX {key} {value}")
        return self._parse_bool_response(response)

    def get(self, key: str) -> Optional[str]:
        """Retrieves a string value by key. Returns None if key does not exist."""
        try:
            response = self._send_and_receive(f"GET {key}")
            return self._parse_string_response(response)
        except MzCacheServerError as e:
            if "not found" in str(e).lower():
                return None
            raise e

    def mset(self, mapping: Dict[str, str]) -> bool:
        """Sets multiple key-value pairs at once. e.g. client.mset({'a': '1', 'b': '2'})"""
        pairs = " ".join(f"{k} {v}" for k, v in mapping.items())
        response = self._send_and_receive(f"MSET {pairs}")
        return self._parse_bool_response(response)

    def mget(self, keys: List[str]) -> List[Optional[str]]:
        """Retrieves multiple values at once."""
        keys_str = " ".join(keys)
        response = self._send_and_receive(f"MGET {keys_str}")
        raw_items = response.split()
        return [self._parse_string_response(item) for item in raw_items]

    def append(self, key: str, value: str) -> bool:
        """Appends a value to a key string."""
        response = self._send_and_receive(f"APPEND {key} {value}")
        return self._parse_bool_response(response)

    def strlen(self, key: str) -> int:
        """Returns the length of the string value stored in a key."""
        response = self._send_and_receive(f"STRLEN {key}")
        return int(response.strip(':'))

    def incr(self, key: str) -> int:
        """Increments the integer value of a key by 1."""
        response = self._send_and_receive(f"INCR {key}")
        return int(response.strip(':'))

    def incrby(self, key: str, amount: int) -> int:
        """Increments the integer value of a key by the given amount."""
        response = self._send_and_receive(f"INCRBY {key} {amount}")
        return int(response.strip(':'))

    def decr(self, key: str) -> int:
        """Decrements the integer value of a key by 1."""
        response = self._send_and_receive(f"DECR {key}")
        return int(response.strip(':'))

    def decrby(self, key: str, amount: int) -> int:
        """Decrements the integer value of a key by the given amount."""
        response = self._send_and_receive(f"DECRBY {key} {amount}")
        return int(response.strip(':'))

    def delete(self, key: str) -> bool:
        """Deletes a key from the database."""
        response = self._send_and_receive(f"DEL {key}")
        return self._parse_bool_response(response)

    # =========================================================================
    # 2. LIST COMMANDS
    # =========================================================================

    def lpush(self, list_name: str, value: str) -> bool:
        """Prepends a value to a list."""
        response = self._send_and_receive(f"LPUSH {list_name} {value}")
        return self._parse_bool_response(response)

    def rpush(self, list_name: str, value: str) -> bool:
        """Appends a value to a list."""
        response = self._send_and_receive(f"RPUSH {list_name} {value}")
        return self._parse_bool_response(response)

    def lpop(self, list_name: str) -> Optional[str]:
        """Removes and returns the first element of a list."""
        return self._parse_string_response(self._send_and_receive(f"LPOP {list_name}"))

    def rpop(self, list_name: str) -> Optional[str]:
        """Removes and returns the last element of a list."""
        return self._parse_string_response(self._send_and_receive(f"RPOP {list_name}"))

    def llen(self, list_name: str) -> int:
        """Returns the length of a list."""
        response = self._send_and_receive(f"LLEN {list_name}")
        return int(response.strip(':'))

    def lindex(self, list_name: str, index: int) -> Optional[str]:
        """Gets an element from a list by its index."""
        return self._parse_string_response(self._send_and_receive(f"LINDEX {list_name} {index}"))

    def lset(self, list_name: str, index: int, value: str) -> bool:
        """Sets the list element at index to value."""
        response = self._send_and_receive(f"LSET {list_name} {index} {value}")
        return self._parse_bool_response(response)

    def lsort(self, list_name: str, order: str = "ASC") -> List[str]:
        """Sorts the list. order can be 'ASC' or 'DESC'."""
        response = self._send_and_receive(f"LSORT {list_name} {order}")
        if response == "$-1" or not response:
            return []
        return response.split()

    def lprint(self, list_name: str) -> str:
        """Returns a string representation of the list contents."""
        return self._send_and_receive(f"LPRINT {list_name}")

    # =========================================================================
    # 3. SET COMMANDS
    # =========================================================================

    def sadd(self, set_name: str, member: str) -> bool:
        """Adds a member to a set."""
        response = self._send_and_receive(f"SADD {set_name} {member}")
        return self._parse_bool_response(response)

    def srem(self, set_name: str, member: str) -> bool:
        """Removes a member from a set."""
        response = self._send_and_receive(f"SREM {set_name} {member}")
        return self._parse_bool_response(response)

    def smembers(self, set_name: str) -> Set[str]:
        """Returns all members of a set."""
        response = self._send_and_receive(f"SMEMBERS {set_name}")
        if response == "$-1" or not response:
            return set()
        return set(response.split())

    def scard(self, set_name: str) -> int:
        """Returns the cardinality (size) of a set."""
        response = self._send_and_receive(f"SCARD {set_name}")
        return int(response.strip(':'))

    def spop(self, set_name: str) -> Optional[str]:
        """Removes and returns a random member from a set."""
        return self._parse_string_response(self._send_and_receive(f"SPOP {set_name}"))

    def sismember(self, set_name: str, member: str) -> bool:
        """Returns True if member is in the set."""
        response = self._send_and_receive(f"SISMEMBER {set_name} {member}")
        return self._parse_bool_response(response)

    def sunion(self, set1: str, set2: str) -> Set[str]:
        """Returns the union of two sets."""
        response = self._send_and_receive(f"SUNION {set1} {set2}")
        if response == "$-1" or not response:
            return set()
        return set(response.split())

    def sinter(self, set1: str, set2: str) -> Set[str]:
        """Returns the intersection of two sets."""
        response = self._send_and_receive(f"SINTER {set1} {set2}")
        if response == "$-1" or not response:
            return set()
        return set(response.split())

    def sdiff(self, set1: str, set2: str) -> Set[str]:
        """Returns the difference between two sets."""
        response = self._send_and_receive(f"SDIFF {set1} {set2}")
        if response == "$-1" or not response:
            return set()
        return set(response.split())

    # =========================================================================
    # 4. HASH (DICTIONARY) COMMANDS
    # =========================================================================

    def hset(self, hash_name: str, field: str, value: str) -> bool:
        """Sets the string value of a hash field."""
        response = self._send_and_receive(f"HSET {hash_name} {field} {value}")
        return self._parse_bool_response(response)

    def hget(self, hash_name: str, field: str) -> Optional[str]:
        """Gets the value of a hash field."""
        return self._parse_string_response(self._send_and_receive(f"HGET {hash_name} {field}"))

    def hdel(self, hash_name: str, field: str) -> bool:
        """Deletes a hash field."""
        response = self._send_and_receive(f"HDEL {hash_name} {field}")
        return self._parse_bool_response(response)

    def hexists(self, hash_name: str, field: str) -> bool:
        """Returns True if a hash field exists."""
        response = self._send_and_receive(f"HEXISTS {hash_name} {field}")
        return self._parse_bool_response(response)

    def hlen(self, hash_name: str) -> int:
        """Returns the number of fields in a hash."""
        response = self._send_and_receive(f"HLEN {hash_name}")
        return int(response.strip(':'))

    # =========================================================================
    # 5. TTL & EXPIRATION COMMANDS
    # =========================================================================

    def expire(self, key: str, seconds: int) -> bool:
        """Sets a time-to-live expiration on a key in seconds."""
        response = self._send_and_receive(f"EXPIRE {key} {seconds}")
        return self._parse_bool_response(response)

    def ttl(self, key: str) -> int:
        """
        Returns the remaining time to live of a key.
        Returns -2 if the key does not exist.
        Returns -1 if the key exists but has no associated TTL.
        """
        response = self._send_and_receive(f"TTL {key}")
        return int(response.strip(':'))

    # =========================================================================
    # Context Manager
    # =========================================================================
    def __enter__(self) -> "MzCacheClient":
        return self.connect()

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.disconnect()