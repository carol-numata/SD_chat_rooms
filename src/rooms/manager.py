"""
Room Manager.
Gerencia ciclo de vida das salas: criação, ingresso, saída, listagem.
"""

import re
import uuid
import asyncio
import logging
from typing import Dict, List, Optional, Any

from src.rooms.room import Room, RoomMember
from src.config import RoomRole
from src.storage.engine import StorageEngine

logger = logging.getLogger(__name__)


def slugify(text: str) -> str:
    """Converte texto para slug URL-friendly."""
    text = text.lower().strip()
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"[\s_]+", "-", text)
    text = re.sub(r"-+", "-", text)
    return text[:50]


class RoomManager:
    """
    Gerencia todas as salas do nó.
    
    Responsável por:
    - Criar e remover salas
    - Controlar ingresso/saída de membros
    - Manter diretório local de salas conhecidas
    - Delegar mensagens ao líder correto
    """

    def __init__(self, storage: StorageEngine):
        self.storage = storage
        # Salas ativas no nó: {room_id: Room}
        self._rooms: Dict[str, Room] = {}
        # Diretório de salas conhecidas na rede (via gossip)
        self._directory: Dict[str, Dict[str, Any]] = {}

    def create_room(self, name: str, destination: str,
                    creator_uuid: str, creator_node_id: int,
                    creator_username: str,
                    creator_ws=None) -> Room:
        """
        Cria uma nova sala de chat.
        
        Args:
            name: Nome legível da sala
            destination: Destino de viagem
            creator_uuid: UUID do nó criador
            creator_node_id: ID numérico do criador
            creator_username: Nome do criador
        Returns:
            Room criada
        """
        slug = slugify(name)
        dest_slug = slugify(destination)
        room_id = f"room://{dest_slug}/{slug}-{uuid.uuid4().hex[:8]}"

        room = Room(
            room_id=room_id,
            name=name,
            destination=destination,
            creator_uuid=creator_uuid,
        )

        # Criador é automaticamente OWNER e primeiro membro
        room.add_member(
            node_uuid=creator_uuid,
            node_id=creator_node_id,
            username=creator_username,
            ws=creator_ws,
            role=RoomRole.OWNER,
        )

        # Criador é o primeiro líder
        room.set_leader(creator_uuid, creator_node_id)

        self._rooms[room_id] = room
        self._directory[room_id] = room.to_dict()

        logger.info(
            "Sala criada: %s (%s) por %s",
            name, room_id, creator_username
        )
        return room

    def get_room(self, room_id: str) -> Optional[Room]:
        """Busca sala ativa por ID."""
        return self._rooms.get(room_id)

    def get_rooms(self) -> List[Room]:
        """Lista todas as salas ativas neste nó."""
        return list(self._rooms.values())

    def get_room_ids(self) -> List[str]:
        """Lista IDs de salas ativas."""
        return list(self._rooms.keys())

    def join_room(self, room_id: str, node_uuid: str,
                  node_id: int, username: str,
                  ws=None) -> Optional[RoomMember]:
        """
        Adiciona membro a uma sala existente.
        Retorna RoomMember ou None se sala não existe.
        """
        room = self._rooms.get(room_id)
        if not room:
            logger.warning("Tentativa de ingressar em sala inexistente: %s", room_id)
            return None

        if room.has_member(node_uuid):
            # Já é membro, atualiza websocket
            member = room.get_member(node_uuid)
            if member:
                member.ws = ws
            return member

        member = room.add_member(
            node_uuid=node_uuid,
            node_id=node_id,
            username=username,
            ws=ws,
        )
        return member

    def leave_room(self, room_id: str, node_uuid: str) -> bool:
        """
        Remove membro de uma sala.
        Retorna True se removido com sucesso.
        """
        room = self._rooms.get(room_id)
        if not room:
            return False
        member = room.remove_member(node_uuid)
        if member and room.member_count == 0:
            # Sala vazia, remove
            self._rooms.pop(room_id, None)
            logger.info("Sala %s removida (vazia)", room_id)
        return member is not None

    def remove_room(self, room_id: str) -> bool:
        """Remove uma sala completamente."""
        removed = self._rooms.pop(room_id, None)
        self._directory.pop(room_id, None)
        return removed is not None

    def register_known_room(self, room_info: Dict[str, Any]) -> None:
        """Registra sala conhecida no diretório (recebida via gossip)."""
        room_id = room_info.get("room_id", "")
        if room_id:
            self._directory[room_id] = room_info

    def get_directory(self) -> List[Dict[str, Any]]:
        """Lista todas as salas conhecidas (ativas + diretório)."""
        result = {}
        # Salas ativas têm prioridade
        for room_id, room in self._rooms.items():
            result[room_id] = room.to_dict()
        # Adiciona salas do diretório que não são ativas localmente
        for room_id, info in self._directory.items():
            if room_id not in result:
                result[room_id] = info
        return list(result.values())

    def search_rooms(self, query: str) -> List[Dict[str, Any]]:
        """Busca salas por nome ou destino."""
        query_lower = query.lower()
        results = []
        for info in self.get_directory():
            name = info.get("name", "").lower()
            dest = info.get("destination", "").lower()
            if query_lower in name or query_lower in dest:
                results.append(info)
        return results

    async def persist_room(self, room: Room) -> None:
        """Persiste sala no banco de dados."""
        await self.storage.create_room(
            room_id=room.room_id,
            name=room.name,
            destination=room.destination,
            leader_id=room.leader_uuid or "",
        )

    async def persist_member(self, room_id: str, node_uuid: str,
                              role: str = "MEMBER") -> None:
        """Persiste membro no banco de dados."""
        await self.storage.add_room_member(room_id, node_uuid, role)