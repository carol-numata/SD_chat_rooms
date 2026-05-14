"""
Replication Manager.
Coordena replicação do estado entre líder e réplicas de backup.
"""

import asyncio
import logging
import json
from typing import Dict, List, Any, Optional, Set

from src.replication.antientropy import MerkleTree
from src.storage.engine import StorageEngine
from src.network.protocol import (
    replication_sync_msg, replication_ack_msg,
    serialize, deserialize,
)

logger = logging.getLogger(__name__)


class ReplicationManager:
    """
    Gerencia replicação de dados entre nós.
    
    - Líder: envia dados para réplicas de backup
    - Backup: recebe e armazena dados do líder
    - Anti-entropia: sincronização periódica via Merkle Tree
    """

    def __init__(
        self,
        storage: StorageEngine,
        replication_factor: int = 3,
        write_quorum: int = 2,
        anti_entropy_interval: float = 30.0,
    ):
        self.storage = storage
        self.replication_factor = replication_factor
        self.write_quorum = write_quorum
        self.anti_entropy_interval = anti_entropy_interval

        # Réplicas de backup por sala: {room_id: {node_uuid: ws}}
        self._backups: Dict[str, Dict[str, object]] = {}

        # Merkle trees por sala (cache)
        self._merkle_cache: Dict[str, MerkleTree] = {}

        # Indica se este nó é líder de alguma sala
        self._leader_rooms: Set[str] = set()

    def set_as_leader(self, room_id: str) -> None:
        """Marca este nó como líder de uma sala."""
        self._leader_rooms.add(room_id)

    def unset_as_leader(self, room_id: str) -> None:
        """Remove papel de líder."""
        self._leader_rooms.discard(room_id)

    def add_backup(self, room_id: str, node_uuid: str,
                   ws: object) -> None:
        """Adiciona nó de backup para uma sala."""
        if room_id not in self._backups:
            self._backups[room_id] = {}
        self._backups[room_id][node_uuid] = ws
        logger.info(
            "Backup adicionado para sala %s: %s",
            room_id, node_uuid[:8]
        )

    def remove_backup(self, room_id: str, node_uuid: str) -> None:
        """Remove nó de backup."""
        if room_id in self._backups:
            self._backups[room_id].pop(node_uuid, None)

    async def replicate_message(self, room_id: str,
                                 message: Dict[str, Any]) -> bool:
        """
        Replica uma mensagem para os nós de backup.
        Retorna True se quorum de escrita foi atingido.
        """
        if room_id not in self._leader_rooms:
            return True  # Não é líder, não replica

        backups = self._backups.get(room_id, {})
        if not backups:
            return True  # Sem backups, aceita

        # Invalida cache de Merkle
        self._merkle_cache.pop(room_id, None)

        # Envia para todas as réplicas
        ack_count = 1  # Conta o próprio líder
        ack_event = asyncio.Event()

        async def send_to_backup(node_uuid: str, ws):
            nonlocal ack_count
            try:
                merkle = await self._get_merkle_tree(room_id)
                msg = serialize(replication_sync_msg(
                    room_id, [message], merkle.get_root_hash()
                ))
                await ws.send(msg)

                # Aguarda ACK com timeout
                try:
                    response_raw = await asyncio.wait_for(
                        ws.recv(), timeout=5.0
                    )
                    response = deserialize(response_raw)
                    params = response.get("params", {})
                    if params.get("success"):
                        ack_count += 1
                        if ack_count >= self.write_quorum:
                            ack_event.set()
                except asyncio.TimeoutError:
                    logger.warning(
                        "Timeout de replicação para %s", node_uuid[:8]
                    )
            except Exception as e:
                logger.warning(
                    "Erro ao replicar para %s: %s", node_uuid[:8], e
                )

        tasks = [
            send_to_backup(uid, ws)
            for uid, ws in backups.items()
        ]
        # Executa em paralelo
        await asyncio.gather(*tasks, return_exceptions=True)

        # Aguarda quorum com timeout
        try:
            await asyncio.wait_for(ack_event.wait(), timeout=5.0)
            return True
        except asyncio.TimeoutError:
            logger.warning(
                "Quorum de escrita não atingido para sala %s (%d/%d)",
                room_id, ack_count, self.write_quorum
            )
            return ack_count >= self.write_quorum

    async def handle_sync_request(self, message: Dict[str, Any],
                                   ws) -> None:
        """
        Processa pedido de sincronização (recebido como backup).
        Salva mensagens e responde com ACK.
        """
        params = message.get("params", {})
        room_id = params.get("room_id", "")
        messages = params.get("messages", [])
        remote_root = params.get("merkle_root", "")

        # Salva mensagens recebidas
        saved_count = 0
        for msg in messages:
            try:
                await self.storage.save_message(
                    msg_id=msg.get("msg_id", msg.get("original_msg_id", "")),
                    room_id=room_id,
                    sender_id=msg.get("sender_id", ""),
                    sender_name=msg.get("sender_name", ""),
                    content=msg.get("content", ""),
                    lamport_ts=msg.get("timestamp", msg.get("lamport_ts", 0)),
                    wall_clock=msg.get("wall_clock", ""),
                    signature=msg.get("signature", ""),
                )
                saved_count += 1
            except Exception as e:
                logger.error("Erro ao salvar mensagem replicada: %s", e)

        # Invalida cache
        self._merkle_cache.pop(room_id, None)

        # Envia ACK
        ack = serialize(replication_ack_msg(room_id, saved_count > 0))
        try:
            await ws.send(ack)
        except Exception as e:
            logger.warning("Erro ao enviar ACK de replicação: %s", e)

        logger.info(
            "Replicação recebida: %d mensagens para sala %s",
            saved_count, room_id
        )

    async def periodic_sync(self) -> None:
        """
        Loop de anti-entropia periódica.
        Executa como corrotina dedicada no líder.
        """
        logger.info("Anti-entropia: loop iniciado (intervalo: %.0fs)",
                    self.anti_entropy_interval)
        while True:
            try:
                await asyncio.sleep(self.anti_entropy_interval)
                for room_id in list(self._leader_rooms):
                    await self._sync_room(room_id)
            except asyncio.CancelledError:
                logger.info("Anti-entropia: loop encerrado")
                break
            except Exception as e:
                logger.error("Erro na anti-entropia: %s", e)

    async def _sync_room(self, room_id: str) -> None:
        """Executa anti-entropia para uma sala."""
        backups = self._backups.get(room_id, {})
        if not backups:
            return

        # Busca todas as mensagens e constrói Merkle Tree
        messages = await self.storage.get_all_messages(room_id)
        local_tree = MerkleTree(messages)
        local_root = local_tree.get_root_hash()

        logger.debug(
            "Anti-entropia sala %s: %d mensagens, root=%s",
            room_id, len(messages), local_root[:16]
        )

        # Envia root hash para cada backup
        for node_uuid, ws in list(backups.items()):
            try:
                msg = serialize(replication_sync_msg(
                    room_id, messages, local_root
                ))
                await ws.send(msg)
            except Exception as e:
                logger.warning(
                    "Anti-entropia falhou para backup %s: %s",
                    node_uuid[:8], e
                )

    async def _get_merkle_tree(self, room_id: str) -> MerkleTree:
        """Obtém Merkle Tree de uma sala (com cache)."""
        if room_id not in self._merkle_cache:
            messages = await self.storage.get_all_messages(room_id)
            self._merkle_cache[room_id] = MerkleTree(messages)
        return self._merkle_cache[room_id]