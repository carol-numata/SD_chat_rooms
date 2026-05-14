"""
Classe Room - representa o estado de uma sala de chat.
"""

import logging
from typing import Dict, Set, Optional, Any, List
from dataclasses import dataclass, field
from datetime import datetime

from src.config import RoomRole
from src.security.acl import RoomACL

logger = logging.getLogger(__name__)


@dataclass
class RoomMember:
    """Membro de uma sala."""
    node_uuid: str
    node_id: int
    username: str
    ws: Optional[object] = None
    role: RoomRole = RoomRole.MEMBER
    joined_at: str = field(default_factory=lambda: datetime.utcnow().isoformat())


class Room:
    """
    Representa uma sala de chat com seus membros e estado.
    
    Cada sala mantém:
    - Lista de membros com roles
    - ACL de controle de acesso
    - Referência ao líder atual
    - Metadados (destino, nome, etc.)
    """

    def __init__(self, room_id: str, name: str,
                 destination: str, creator_uuid: str):
        self.room_id = room_id
        self.name = name
        self.destination = destination
        self.created_at = datetime.utcnow().isoformat()

        # Membros: {node_uuid: RoomMember}
        self._members: Dict[str, RoomMember] = {}

        # Líder atual
        self.leader_uuid: Optional[str] = None
        self.leader_id: Optional[int] = None

        # ACL
        self.acl = RoomACL(room_id, creator_uuid)

    def add_member(self, node_uuid: str, node_id: int,
                   username: str, ws=None,
                   role: RoomRole = RoomRole.MEMBER) -> RoomMember:
        """Adiciona membro à sala."""
        member = RoomMember(
            node_uuid=node_uuid,
            node_id=node_id,
            username=username,
            ws=ws,
            role=role,
        )
        self._members[node_uuid] = member
        self.acl.add_member(node_uuid, role)
        logger.info(
            "Membro %s (%s) adicionado à sala %s",
            username, node_uuid[:8], self.room_id
        )
        return member

    def remove_member(self, node_uuid: str) -> Optional[RoomMember]:
        """Remove membro da sala."""
        member = self._members.pop(node_uuid, None)
        if member:
            self.acl.remove_member(node_uuid)
            logger.info(
                "Membro %s removido da sala %s",
                node_uuid[:8], self.room_id
            )
        return member

    def get_member(self, node_uuid: str) -> Optional[RoomMember]:
        """Busca membro por UUID."""
        return self._members.get(node_uuid)

    def has_member(self, node_uuid: str) -> bool:
        """Verifica se UUID é membro da sala."""
        return node_uuid in self._members

    def set_leader(self, leader_uuid: str, leader_id: int) -> None:
        """Define o líder da sala."""
        self.leader_uuid = leader_uuid
        self.leader_id = leader_id
        logger.info(
            "Líder da sala %s: %s (ID %d)",
            self.room_id, leader_uuid[:8], leader_id
        )

    def get_members_list(self) -> List[Dict[str, Any]]:
        """Retorna lista de membros para broadcast."""
        return [
            {
                "node_uuid": m.node_uuid,
                "node_id": m.node_id,
                "username": m.username,
                "role": m.role.value,
            }
            for m in self._members.values()
        ]

    def get_member_websockets(self) -> Dict[str, object]:
        """Retorna mapa de UUIDs → websockets (para broadcast)."""
        return {
            uid: m.ws for uid, m in self._members.items()
            if m.ws is not None
        }

    def get_peer_map_by_node_id(self) -> Dict[int, object]:
        """Retorna mapa de node_id → websocket (para eleição Bully)."""
        return {
            m.node_id: m.ws
            for m in self._members.values()
            if m.ws is not None
        }

    def get_uuid_map_by_node_id(self) -> Dict[int, str]:
        """Retorna mapa de node_id → node_uuid."""
        return {
            m.node_id: m.node_uuid
            for m in self._members.values()
        }

    @property
    def member_count(self) -> int:
        return len(self._members)

    @property
    def member_uuids(self) -> Set[str]:
        return set(self._members.keys())

    def to_dict(self) -> Dict[str, Any]:
        """Serializa sala para dicionário."""
        return {
            "room_id": self.room_id,
            "name": self.name,
            "destination": self.destination,
            "created_at": self.created_at,
            "leader_uuid": self.leader_uuid,
            "leader_id": self.leader_id,
            "member_count": self.member_count,
            "members": self.get_members_list(),
        }

    def __repr__(self) -> str:
        return (
            f"Room(id={self.room_id}, name='{self.name}', "
            f"members={self.member_count}, "
            f"leader={self.leader_uuid[:8] if self.leader_uuid else 'None'})"
        )