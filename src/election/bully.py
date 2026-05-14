"""
Algoritmo Bully para eleição dinâmica de líder por sala.

O nó com maior ID numérico vence a eleição.
Cada sala mantém sua própria instância de eleição.
"""

import asyncio
import logging
from typing import Dict, Optional, Callable, Awaitable, Set

from src.network.protocol import (
    election_start_msg, election_ok_msg, election_coordinator_msg,
    serialize,
)

logger = logging.getLogger(__name__)


class BullyElection:
    """
    Implementação do Algoritmo Bully para uma sala específica.
    
    Etapas:
    1. Detecção: Monitor detecta ausência de heartbeat do líder
    2. Início: Nó envia ELECTION a todos com ID > seu
    3. Resposta: Nó com ID maior responde OK e inicia própria eleição
    4. Vitória: Se nenhum OK recebido em T_timeout, declara-se líder
    5. Anúncio: Novo líder envia COORDINATOR a todos
    """

    def __init__(
        self,
        node_id: int,
        node_uuid: str,
        room_id: str,
        election_timeout: float = 3.0,
        on_leader_elected: Optional[Callable[[int, str], Awaitable]] = None,
        on_became_leader: Optional[Callable[[], Awaitable]] = None,
        is_leader_of_other_room: Optional[Callable[["BullyElection"], bool]] = None,
    ):
        self.node_id = node_id
        self.node_uuid = node_uuid
        self.room_id = room_id
        self.election_timeout = election_timeout

        # Estado
        self.is_leader = False
        self.current_leader_id: Optional[int] = None
        self.current_leader_uuid: Optional[str] = None
        self.election_in_progress = False

        # Peers da sala: {node_id_numerico: websocket}
        self._peers: Dict[int, object] = {}
        # Mapa node_id → node_uuid
        self._peer_uuids: Dict[int, str] = {}

        # Evento para sinalizar recebimento de OK
        self._ok_received = asyncio.Event()

        # Callbacks
        self._on_leader_elected = on_leader_elected
        self._on_became_leader = on_became_leader

        # Callback que verifica se este nó já é líder de outra sala.
        # Restrição: um nó só pode ser líder de UMA sala por vez.
        self._is_leader_of_other_room = is_leader_of_other_room

        # IDs de peers que responderam OK
        self._ok_responses: Set[int] = set()

    def set_peers(self, peers: Dict[int, object],
                  peer_uuids: Dict[int, str]) -> None:
        """Atualiza lista de peers da sala."""
        self._peers = peers
        self._peer_uuids = peer_uuids

    def add_peer(self, node_id: int, ws: object,
                 node_uuid: str) -> None:
        """Adiciona peer à eleição."""
        self._peers[node_id] = ws
        self._peer_uuids[node_id] = node_uuid

    def remove_peer(self, node_id: int) -> None:
        """Remove peer da eleição."""
        self._peers.pop(node_id, None)
        self._peer_uuids.pop(node_id, None)

    async def start_election(self) -> None:
        """
        Inicia uma eleição Bully.
        Envia ELECTION a todos os nós com ID maior.
        
        Restrição: se este nó já é líder de outra sala, NÃO participa
        da eleição como candidato (não disputa nem responde OK).
        """
        if self.election_in_progress:
            logger.debug(
                "[Sala %s] Eleição já em progresso, ignorando",
                self.room_id
            )
            return

        # ── Restrição de líder único ──
        # Se já é líder de outra sala, não pode competir nesta.
        # Comporta-se como se não existisse (não envia ELECTION).
        if self._is_leader_of_other_room and self._is_leader_of_other_room(self):
            logger.info(
                "[Sala %s] Nó %d já é líder de outra sala. "
                "Não participa desta eleição.",
                self.room_id, self.node_id
            )
            self.election_in_progress = False
            return

        self.election_in_progress = True
        self.is_leader = False
        self._ok_received.clear()
        self._ok_responses.clear()

        logger.info(
            "[Sala %s] Nó %d iniciando eleição Bully",
            self.room_id, self.node_id
        )

        # Encontra peers com ID maior
        higher_peers = {
            nid: ws for nid, ws in self._peers.items()
            if nid > self.node_id
        }

        if not higher_peers:
            # Nenhum peer com ID maior → vitória imediata
            logger.info(
                "[Sala %s] Nenhum peer com ID maior. Auto-eleição.",
                self.room_id
            )
            await self._declare_victory()
            return

        # Envia ELECTION a todos com ID superior
        msg = serialize(election_start_msg(self.node_id, self.room_id))
        send_tasks = []
        for nid, ws in higher_peers.items():
            send_tasks.append(self._safe_send(ws, msg, nid))

        await asyncio.gather(*send_tasks, return_exceptions=True)

        # Aguarda OK com timeout
        try:
            await asyncio.wait_for(
                self._ok_received.wait(),
                timeout=self.election_timeout,
            )
            # Recebeu OK → outro nó com ID maior assumirá
            logger.info(
                "[Sala %s] Recebeu OK de %s. Aguardando COORDINATOR.",
                self.room_id, self._ok_responses
            )
            self.election_in_progress = False
        except asyncio.TimeoutError:
            # Nenhum OK → este nó vence
            logger.info(
                "[Sala %s] Timeout sem OK. Nó %d vence eleição.",
                self.room_id, self.node_id
            )
            await self._declare_victory()

    async def _declare_victory(self) -> None:
        """Declara-se líder e anuncia a todos os peers."""
        self.is_leader = True
        self.current_leader_id = self.node_id
        self.current_leader_uuid = self.node_uuid
        self.election_in_progress = False

        logger.info(
            "[Sala %s] *** Nó %d é o novo LÍDER ***",
            self.room_id, self.node_id
        )

        # Anuncia COORDINATOR a todos
        msg = serialize(
            election_coordinator_msg(
                self.node_id, self.room_id, self.node_uuid
            )
        )
        send_tasks = []
        for nid, ws in self._peers.items():
            send_tasks.append(self._safe_send(ws, msg, nid))

        await asyncio.gather(*send_tasks, return_exceptions=True)

        # Callback
        if self._on_became_leader:
            await self._on_became_leader()

    async def handle_election_start(self, sender_id: int) -> None:
        """
        Recebe mensagem ELECTION de outro nó.
        Se nosso ID é maior, responde OK e inicia própria eleição.
        
        Restrição: se já é líder de outra sala, NÃO responde OK,
        comportando-se como se tivesse ID menor, para que outro nó
        possa vencer esta eleição.
        """
        # ── Restrição de líder único ──
        if self._is_leader_of_other_room and self._is_leader_of_other_room(self):
            logger.info(
                "[Sala %s] Recebeu ELECTION de %d, mas já é líder "
                "de outra sala. Não responde OK.",
                self.room_id, sender_id
            )
            return

        if self.node_id > sender_id:
            logger.info(
                "[Sala %s] Recebeu ELECTION de %d (menor). Respondendo OK.",
                self.room_id, sender_id
            )
            # Responde OK
            if sender_id in self._peers:
                msg = serialize(
                    election_ok_msg(self.node_id, self.room_id)
                )
                await self._safe_send(
                    self._peers[sender_id], msg, sender_id
                )

            # Inicia própria eleição (se ainda não em progresso)
            if not self.election_in_progress:
                await self.start_election()
        else:
            logger.debug(
                "[Sala %s] Recebeu ELECTION de %d (maior). Ignorando.",
                self.room_id, sender_id
            )

    async def handle_election_ok(self, responder_id: int) -> None:
        """Recebe OK de um nó com ID maior."""
        logger.info(
            "[Sala %s] Recebeu OK de nó %d",
            self.room_id, responder_id
        )
        self._ok_responses.add(responder_id)
        self._ok_received.set()

    async def handle_coordinator(self, leader_id: int,
                                  leader_uuid: str) -> None:
        """Recebe anúncio COORDINATOR do novo líder."""
        logger.info(
            "[Sala %s] Novo líder anunciado: nó %d (%s)",
            self.room_id, leader_id, leader_uuid[:8]
        )
        self.current_leader_id = leader_id
        self.current_leader_uuid = leader_uuid
        self.is_leader = (leader_id == self.node_id)
        self.election_in_progress = False

        if self._on_leader_elected:
            await self._on_leader_elected(leader_id, leader_uuid)

    async def _safe_send(self, ws, msg: str, peer_id: int) -> None:
        """Envia mensagem com tratamento de erro."""
        try:
            await ws.send(msg)
        except Exception as e:
            logger.warning(
                "[Sala %s] Erro ao enviar para peer %d: %s",
                self.room_id, peer_id, e
            )

    def get_leader_ws(self):
        """Retorna websocket do líder atual (ou None se é o próprio nó)."""
        if self.is_leader or self.current_leader_id is None:
            return None
        return self._peers.get(self.current_leader_id)