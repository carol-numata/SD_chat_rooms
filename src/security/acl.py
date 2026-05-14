"""
Controle de Acesso (ACL) por sala.
Define permissões OWNER, MODERATOR, MEMBER.
"""

import logging
from typing import Dict, Set, Optional
from src.config import RoomRole

logger = logging.getLogger(__name__)


class Permission:
    """Define as permissões para cada nível de acesso."""
    SEND_MESSAGE = "send_message"
    READ_HISTORY = "read_history"
    LEAVE_ROOM = "leave_room"
    REMOVE_MEMBER = "remove_member"
    DELETE_MESSAGE = "delete_message"
    MUTE_USER = "mute_user"
    MODIFY_ACL = "modify_acl"
    PROMOTE_MEMBER = "promote_member"
    CREATE_ROOM = "create_room"
    DELETE_ROOM = "delete_room"

    # Mapeamento de roles para permissões
    ROLE_PERMISSIONS: Dict[RoomRole, Set[str]] = {
        RoomRole.MEMBER: {
            SEND_MESSAGE, READ_HISTORY, LEAVE_ROOM,
        },
        RoomRole.MODERATOR: {
            SEND_MESSAGE, READ_HISTORY, LEAVE_ROOM,
            REMOVE_MEMBER, DELETE_MESSAGE, MUTE_USER,
        },
        RoomRole.OWNER: {
            SEND_MESSAGE, READ_HISTORY, LEAVE_ROOM,
            REMOVE_MEMBER, DELETE_MESSAGE, MUTE_USER,
            MODIFY_ACL, PROMOTE_MEMBER, CREATE_ROOM, DELETE_ROOM,
        },
    }


class RoomACL:
    """
    Lista de controle de acesso para uma sala.
    Mantida pelo líder da sala.
    """

    def __init__(self, room_id: str, owner_uuid: str):
        self.room_id = room_id
        self._roles: Dict[str, RoomRole] = {
            owner_uuid: RoomRole.OWNER,
        }
        self._muted: Set[str] = set()

    def add_member(self, node_uuid: str,
                   role: RoomRole = RoomRole.MEMBER) -> None:
        """Adiciona membro com role padrão MEMBER."""
        if node_uuid not in self._roles:
            self._roles[node_uuid] = role
            logger.info(
                "Membro %s adicionado à sala %s como %s",
                node_uuid[:8], self.room_id, role.value
            )

    def remove_member(self, node_uuid: str) -> None:
        """Remove membro da sala."""
        self._roles.pop(node_uuid, None)
        self._muted.discard(node_uuid)

    def get_role(self, node_uuid: str) -> Optional[RoomRole]:
        """Retorna o role de um membro."""
        return self._roles.get(node_uuid)

    def set_role(self, node_uuid: str, role: RoomRole) -> None:
        """Define o role de um membro."""
        if node_uuid in self._roles:
            self._roles[node_uuid] = role

    def has_permission(self, node_uuid: str, permission: str) -> bool:
        """Verifica se um membro tem determinada permissão."""
        role = self._roles.get(node_uuid)
        if role is None:
            return False
        if node_uuid in self._muted and permission == Permission.SEND_MESSAGE:
            return False
        return permission in Permission.ROLE_PERMISSIONS.get(role, set())

    def mute_user(self, node_uuid: str) -> None:
        """Silencia um usuário na sala."""
        self._muted.add(node_uuid)

    def unmute_user(self, node_uuid: str) -> None:
        """Remove silenciamento."""
        self._muted.discard(node_uuid)

    def is_muted(self, node_uuid: str) -> bool:
        """Verifica se usuário está silenciado."""
        return node_uuid in self._muted

    def get_members(self) -> Dict[str, str]:
        """Retorna todos os membros e seus roles."""
        return {uid: role.value for uid, role in self._roles.items()}

    def member_count(self) -> int:
        """Retorna número de membros."""
        return len(self._roles)

    def to_dict(self) -> dict:
        """Serializa ACL para dicionário."""
        return {
            "room_id": self.room_id,
            "roles": {uid: role.value for uid, role in self._roles.items()},
            "muted": list(self._muted),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "RoomACL":
        """Reconstrói ACL a partir de dicionário."""
        acl = cls.__new__(cls)
        acl.room_id = data["room_id"]
        acl._roles = {
            uid: RoomRole(role) for uid, role in data["roles"].items()
        }
        acl._muted = set(data.get("muted", []))
        return acl