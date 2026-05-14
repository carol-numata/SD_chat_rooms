"""
Configurações globais e constantes do sistema distribuído.
"""

import uuid
import hashlib
import time
from dataclasses import dataclass, field
from typing import List
from enum import Enum, auto


class NodeState(Enum):
    """Estados possíveis de um nó no sistema."""
    INIT        = auto()
    JOINING     = auto()
    ACTIVE_PEER = auto()
    LEADER      = auto()
    ELECTING    = auto()
    LEAVING     = auto()
    TERMINATED  = auto()


class PeerStatus(Enum):
    """Status de um peer na membership view."""
    ALIVE   = "alive"
    SUSPECT = "suspect"
    FAILED  = "failed"


class RoomRole(Enum):
    """Níveis de permissão em uma sala."""
    OWNER     = "OWNER"
    MODERATOR = "MODERATOR"
    MEMBER    = "MEMBER"


# ── Constantes do protocolo ──
JSONRPC_VERSION    = "2.0"
MULTICAST_GROUP    = "239.1.1.1"
MULTICAST_PORT     = 5000
DEFAULT_WS_PORT    = 8765
BUFFER_SIZE        = 65536


# ── Métodos JSON-RPC ──
class Methods:
    CHAT_SEND             = "chat.send"
    CHAT_BROADCAST        = "chat.broadcast"
    CHAT_HISTORY          = "chat.history"
    ROOM_JOIN             = "room.join"
    ROOM_LEAVE            = "room.leave"
    ROOM_MEMBERS          = "room.members"
    ROOM_LIST             = "room.list"
    ROOM_CREATE           = "room.create"
    ELECTION_START        = "election.start"
    ELECTION_OK           = "election.ok"
    ELECTION_COORDINATOR  = "election.coordinator"
    REPLICATION_SYNC      = "replication.sync"
    REPLICATION_ACK       = "replication.ack"
    REPLICATION_REQUEST   = "replication.request"
    HEARTBEAT_PING        = "heartbeat.ping"
    HEARTBEAT_PONG        = "heartbeat.pong"
    DISCOVERY_ANNOUNCE    = "discovery.announce"
    DISCOVERY_RESPONSE    = "discovery.response"
    AUTH_CHALLENGE        = "auth.challenge"
    AUTH_RESPONSE         = "auth.response"
    AUTH_RESULT           = "auth.result"


@dataclass
class NodeConfig:
    """Configuração completa de um nó do sistema distribuído (modo memória)."""

    # ── Rede ──
    host:            str       = "0.0.0.0"
    port:            int       = DEFAULT_WS_PORT
    username:        str       = "anonymous"
    bootstrap_nodes: List[str] = field(default_factory=list)

    # ── Identificação (gerada automaticamente em __post_init__) ──
    node_uuid: str = field(default="", init=False)
    node_id:   int = field(default=0,  init=False)

    # ── Timeouts e intervalos (segundos) ──
    heartbeat_interval:    float = 2.0
    election_timeout:      float = 3.0
    suspect_timeout:       float = 5.0
    failure_timeout:       float = 15.0
    reconnect_max_retries: int   = 8
    reconnect_base_delay:  float = 1.0
    message_timeout:       float = 3.0

    # ── Replicação ──
    replication_factor:   int   = 3
    write_quorum:         int   = 2
    anti_entropy_interval: float = 30.0

    # ── Rate limiting ──
    max_message_rate: int = 50  # mensagens por segundo

    # ── Descoberta ──
    multicast_group: str = MULTICAST_GROUP
    multicast_port:  int = MULTICAST_PORT

    def __post_init__(self):
        # Gera UUID único e ID numérico determinístico para o Bully
        self.node_uuid = str(uuid.uuid4())
        raw = f"{self.node_uuid}:{time.time_ns()}"
        self.node_id = int(
            hashlib.sha256(raw.encode()).hexdigest()[:16], 16
        )