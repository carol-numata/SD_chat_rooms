
import asyncio
import logging
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
from collections import defaultdict

logger = logging.getLogger(__name__)


class StorageEngine:
    """
    Engine de persistência em memória.

    Estruturas internas:
    - _rooms:        {room_id: dict}
    - _messages:     {room_id: [dict, ...]}  ordenado por lamport_ts
    - _peers:        {node_uuid: dict}
    - _room_members: {room_id: {node_uuid: dict}}
    """

    def __init__(self, db_path: str = ""):
        # db_path ignorado — mantido só para compatibilidade de interface
        self._rooms:        Dict[str, Dict[str, Any]] = {}
        self._messages:     Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        self._peers:        Dict[str, Dict[str, Any]] = {}
        self._room_members: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
        self._lock = asyncio.Lock()

    def _now(self) -> str:
        """Retorna timestamp ISO 8601 UTC atual."""
        return datetime.now(timezone.utc).isoformat()

    async def initialize(self) -> None:
        """Sem banco de dados, apenas loga a inicialização."""
        logger.info("StorageEngine inicializado (modo memória)")

    async def close(self) -> None:
        """Sem recursos externos para fechar."""
        logger.info("StorageEngine encerrado")

    # ── Rooms ──

    async def create_room(self, room_id: str, name: str,
                          destination: str,
                          leader_id: str = "") -> None:
        """Cria uma nova sala."""
        async with self._lock:
            if room_id not in self._rooms:
                self._rooms[room_id] = {
                    "room_id":     room_id,
                    "name":        name,
                    "destination": destination,
                    "created_at":  self._now(),
                    "leader_id":   leader_id,
                }

    async def get_room(self, room_id: str) -> Optional[Dict[str, Any]]:
        """Busca sala por ID."""
        async with self._lock:
            room = self._rooms.get(room_id)
            return dict(room) if room else None

    async def list_rooms(self) -> List[Dict[str, Any]]:
        """Lista todas as salas."""
        async with self._lock:
            return [dict(r) for r in self._rooms.values()]

    async def update_room_leader(self, room_id: str,
                                  leader_id: str) -> None:
        """Atualiza líder de uma sala."""
        async with self._lock:
            if room_id in self._rooms:
                self._rooms[room_id]["leader_id"] = leader_id

    # ── Messages ──

    async def save_message(self, msg_id: str, room_id: str,
                           sender_id: str, sender_name: str,
                           content: str, lamport_ts: int,
                           wall_clock: str,
                           signature: str = "") -> None:
        """Persiste uma mensagem, mantendo lista ordenada por lamport_ts."""
        async with self._lock:
            # Evita duplicatas pelo msg_id
            existing_ids = {m["msg_id"] for m in self._messages[room_id]}
            if msg_id in existing_ids:
                return

            self._messages[room_id].append({
                "msg_id":      msg_id,
                "room_id":     room_id,
                "sender_id":   sender_id,
                "sender_name": sender_name,
                "content":     content,
                "lamport_ts":  lamport_ts,
                "wall_clock":  wall_clock,
                "signature":   signature,
                "received_at": self._now(),
            })

            # Mantém ordenado por lamport_ts + sender_id (desempate)
            self._messages[room_id].sort(
                key=lambda m: (m["lamport_ts"], m["sender_id"])
            )

    async def get_messages(self, room_id: str,
                           limit: int = 100,
                           after_ts: int = 0) -> List[Dict[str, Any]]:
        """Busca mensagens de uma sala ordenadas por timestamp."""
        async with self._lock:
            msgs = [
                dict(m) for m in self._messages[room_id]
                if m["lamport_ts"] > after_ts
            ]
            return msgs[-limit:]

    async def get_all_messages(self, room_id: str) -> List[Dict[str, Any]]:
        """Busca todas as mensagens de uma sala (para replicação)."""
        async with self._lock:
            return [dict(m) for m in self._messages[room_id]]

    async def get_message_count(self, room_id: str) -> int:
        """Conta mensagens de uma sala."""
        async with self._lock:
            return len(self._messages[room_id])

    # ── Peers ──

    async def save_peer(self, node_uuid: str, node_id: int,
                        address: str, username: str = "",
                        public_key: str = "") -> None:
        """Registra ou atualiza um peer."""
        async with self._lock:
            self._peers[node_uuid] = {
                "node_uuid":  node_uuid,
                "node_id":    node_id,
                "address":    address,
                "username":   username,
                "public_key": public_key,
                "status":     "alive",
                "last_seen":  self._now(),
            }

    async def get_peer(self, node_uuid: str) -> Optional[Dict[str, Any]]:
        """Busca peer por UUID."""
        async with self._lock:
            peer = self._peers.get(node_uuid)
            return dict(peer) if peer else None

    async def update_peer_status(self, node_uuid: str,
                                  status: str) -> None:
        """Atualiza status de um peer."""
        async with self._lock:
            if node_uuid in self._peers:
                self._peers[node_uuid]["status"]    = status
                self._peers[node_uuid]["last_seen"] = self._now()

    async def get_active_peers(self) -> List[Dict[str, Any]]:
        """Lista peers ativos."""
        async with self._lock:
            return [
                dict(p) for p in self._peers.values()
                if p["status"] == "alive"
            ]

    # ── Room Members ──

    async def add_room_member(self, room_id: str, node_uuid: str,
                               role: str = "MEMBER") -> None:
        """Adiciona membro a uma sala."""
        async with self._lock:
            if node_uuid not in self._room_members[room_id]:
                self._room_members[room_id][node_uuid] = {
                    "room_id":   room_id,
                    "node_uuid": node_uuid,
                    "role":      role,
                    "joined_at": self._now(),
                }

    async def remove_room_member(self, room_id: str,
                                  node_uuid: str) -> None:
        """Remove membro de uma sala."""
        async with self._lock:
            self._room_members[room_id].pop(node_uuid, None)

    async def get_room_members(self, room_id: str) -> List[Dict[str, Any]]:
        """Lista membros de uma sala, enriquecido com dados do peer."""
        async with self._lock:
            result = []
            for node_uuid, member in self._room_members[room_id].items():
                entry = dict(member)
                peer  = self._peers.get(node_uuid, {})
                entry["username"] = peer.get("username", "")
                entry["node_id"]  = peer.get("node_id", 0)
                result.append(entry)
            return result