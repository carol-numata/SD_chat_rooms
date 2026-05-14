"""
ChatNode - Ponto de entrada principal.
Orquestra todos os módulos do sistema distribuído.
"""

import asyncio
import uuid
import logging
import time
from typing import Dict, Any, Optional, Callable

from src.config import NodeConfig, Methods, NodeState
from src.network.manager import NetworkManager
from src.network.discovery import DiscoveryService
from src.network.protocol import (
    serialize,
    chat_send_msg, chat_broadcast_msg,
    room_join_msg, room_leave_msg, room_members_msg,
    heartbeat_ping_msg, heartbeat_pong_msg,
)
from src.rooms.manager import RoomManager
from src.rooms.room import Room
from src.election.bully import BullyElection
from src.messaging.broker import MessageBroker
from src.messaging.lamport import LamportClock
from src.replication.manager import ReplicationManager
from src.storage.engine import StorageEngine
from src.security.crypto import CryptoModule

logger = logging.getLogger(__name__)


class ChatNode:
    """
    Nó principal do sistema de chat distribuído.

    Integra todos os módulos:
    - NetworkManager: conexões WebSocket
    - DiscoveryService: descoberta de peers
    - RoomManager: gerenciamento de salas
    - BullyElection: eleição de líder por sala (restrição: líder único)
    - MessageBroker: ordenação e entrega de mensagens
    - ReplicationManager: replicação e anti-entropia
    - StorageEngine: persistência em memória
    - CryptoModule: segurança Ed25519
    """

    def __init__(self, config: NodeConfig):
        self.config = config
        self.state = NodeState.INIT

        # ── Módulos core ──
        self.crypto      = CryptoModule()           # chaves em memória
        self.storage     = StorageEngine()          # storage em memória
        self.clock       = LamportClock(config.node_uuid)
        self.network     = NetworkManager(config, self.crypto)
        self.discovery   = DiscoveryService(config)
        self.rooms       = RoomManager(self.storage)
        self.broker      = MessageBroker(
            config.node_uuid, self.clock, config.max_message_rate
        )
        self.replication = ReplicationManager(
            self.storage,
            config.replication_factor,
            config.write_quorum,
            config.anti_entropy_interval,
        )

        # ── Estado de eleição ──
        # Instâncias Bully por sala: {room_id: BullyElection}
        self._elections: Dict[str, BullyElection] = {}

        # Sala onde este nó é líder (None = não é líder de nenhuma).
        # Restrição: um nó só pode ser líder de UMA sala por vez.
        self._leader_room: Optional[str] = None

        # ── Tasks de controle ──
        self._heartbeat_tasks: Dict[str, asyncio.Task] = {}
        self._monitor_tasks:   Dict[str, asyncio.Task] = {}

        # Último heartbeat recebido por sala: {room_id: monotonic_time}
        self._last_heartbeat: Dict[str, float] = {}

        # Callback de exibição de mensagens (definido pelo CLI)
        self._display_callback: Optional[Callable] = None

        self._setup_callbacks()

    # ─────────────────────────────────────────────
    # Wiring de callbacks
    # ─────────────────────────────────────────────

    def _setup_callbacks(self) -> None:
        """Conecta callbacks entre módulos."""
        self.network.set_message_handler(self._handle_message)
        self.network.set_on_peer_connected(self._on_peer_connected)
        self.network.set_on_peer_disconnected(self._on_peer_disconnected)
        self.discovery.set_on_peer_found(self._on_peer_discovered)

        handlers = {
            Methods.CHAT_SEND:             self._handle_chat_send,
            Methods.CHAT_BROADCAST:        self._handle_chat_broadcast,
            Methods.ROOM_JOIN:             self._handle_room_join,
            Methods.ROOM_LEAVE:            self._handle_room_leave,
            Methods.ELECTION_START:        self._handle_election_start,
            Methods.ELECTION_OK:           self._handle_election_ok,
            Methods.ELECTION_COORDINATOR:  self._handle_election_coordinator,
            Methods.HEARTBEAT_PING:        self._handle_heartbeat_ping,
            Methods.HEARTBEAT_PONG:        self._handle_heartbeat_pong,
            Methods.REPLICATION_SYNC:      self._handle_replication_sync,
        }
        for method, handler in handlers.items():
            self.broker.register_handler(method, handler)

    def set_display_callback(self, callback: Callable) -> None:
        """Define callback para exibição de mensagens no terminal."""
        self._display_callback = callback

    # ─────────────────────────────────────────────
    # Inicialização
    # ─────────────────────────────────────────────

    async def start(self) -> None:
        """Inicializa e inicia todos os serviços."""
        logger.info("=" * 60)
        logger.info("Iniciando ChatNode : %s", self.config.username)
        logger.info("UUID              : %s", self.config.node_uuid)
        logger.info("Node ID           : %d", self.config.node_id)
        logger.info("Porta             : %d", self.config.port)
        logger.info("=" * 60)

        await self.storage.initialize()
        await self.crypto.load_or_generate_keys()
        self.discovery.set_public_key(self.crypto.public_key_hex)

        self.state = NodeState.JOINING

        tasks = [
            asyncio.create_task(self.network.start_server(),      name="ws-server"),
            asyncio.create_task(self.discovery.start_listener(),  name="discovery-listener"),
            asyncio.create_task(self.discovery.announce(),        name="discovery-announce"),
            asyncio.create_task(self.broker.process_queue(),      name="message-broker"),
            asyncio.create_task(self.replication.periodic_sync(), name="anti-entropy"),
        ]

        self.state = NodeState.ACTIVE_PEER

        if self.config.bootstrap_nodes:
            asyncio.create_task(self.discovery.connect_to_bootstrap())

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            logger.info("ChatNode encerrado")

    # ─────────────────────────────────────────────
    # Handlers de conexão
    # ─────────────────────────────────────────────

    async def _on_peer_discovered(self, peer_info: Dict[str, Any]) -> None:
        host = peer_info.get("host", "")
        port = peer_info.get("port", 8765)
        if host:
            await self.network.connect_to_peer(host, port)

    async def _on_peer_connected(self, peer_info: Dict[str, Any], ws) -> None:
        peer_uuid = peer_info.get("node_uuid", "")
        if peer_uuid:
            await self.storage.save_peer(
                node_uuid=peer_uuid,
                node_id=peer_info.get("node_id", 0),
                address=f"{peer_info.get('host','')}:{peer_info.get('port','')}",
                username=peer_info.get("username", ""),
                public_key=peer_info.get("public_key", ""),
            )

    async def _on_peer_disconnected(self, peer_info: Dict[str, Any]) -> None:
        peer_uuid = peer_info.get("node_uuid", "")
        if not peer_uuid:
            return

        await self.storage.update_peer_status(peer_uuid, "failed")

        # Se o peer era líder de alguma sala, dispara eleição
        for room_id, room in list(self.rooms._rooms.items()):
            if room.leader_uuid == peer_uuid:
                logger.warning(
                    "Líder da sala '%s' (%s) desconectou. Iniciando eleição.",
                    room.name, peer_uuid[:8]
                )
                election = self._get_or_create_election(room_id)
                await election.start_election()

    # ─────────────────────────────────────────────
    # Router principal
    # ─────────────────────────────────────────────

    async def _handle_message(self, message: Dict[str, Any],
                               peer_uuid: str, ws) -> None:
        """Recebe qualquer mensagem e enfileira no broker."""
        message["_peer_uuid"] = peer_uuid
        message["_peer_ws"]   = ws
        await self.broker.enqueue(message)

    # ─────────────────────────────────────────────
    # Handlers de chat
    # ─────────────────────────────────────────────

    async def _handle_chat_send(self, message: Dict[str, Any]) -> None:
        """Processa chat.send — só executado pelo líder da sala."""
        params  = message.get("params", {})
        room_id = params.get("room_id", "")
        room    = self.rooms.get_room(room_id)
        if not room:
            return

        election = self._elections.get(room_id)
        if not election or not election.is_leader:
            return

        ts     = await self.clock.tick()
        msg_id = str(uuid.uuid4())

        # Persiste em memória
        await self.storage.save_message(
            msg_id      = msg_id,
            room_id     = room_id,
            sender_id   = params.get("sender_id", ""),
            sender_name = params.get("sender_name", ""),
            content     = params.get("content", ""),
            lamport_ts  = ts,
            wall_clock  = params.get("wall_clock", ""),
            signature   = params.get("signature", ""),
        )

        await self.replication.replicate_message(room_id, {
            "msg_id": msg_id, **params, "timestamp": ts,
        })

        # Broadcast para membros da sala
        broadcast = chat_broadcast_msg(
            sender_id      = params.get("sender_id", ""),
            room_id        = room_id,
            content        = params.get("content", ""),
            lamport_ts     = ts,
            sender_name    = params.get("sender_name", ""),
            original_msg_id= msg_id,
            signature      = params.get("signature", ""),
        )
        msg_str = serialize(broadcast)

        for uid, peer_ws in room.get_member_websockets().items():
            if uid == params.get("sender_id"):
                continue
            try:
                await peer_ws.send(msg_str)
            except Exception as e:
                logger.warning("Broadcast falhou para %s: %s", uid[:8], e)

        if self._display_callback:
            await self._display_callback({
                "room_id":     room_id,
                "sender_name": params.get("sender_name", ""),
                "content":     params.get("content", ""),
                "timestamp":   ts,
            })

    async def _handle_chat_broadcast(self, message: Dict[str, Any]) -> None:
        """Processa chat.broadcast — executado por peers (não-líder)."""
        params  = message.get("params", {})
        room_id = params.get("room_id", "")

        await self.storage.save_message(
            msg_id      = params.get("original_msg_id", str(uuid.uuid4())),
            room_id     = room_id,
            sender_id   = params.get("sender_id", ""),
            sender_name = params.get("sender_name", ""),
            content     = params.get("content", ""),
            lamport_ts  = params.get("timestamp", 0),
            wall_clock  = params.get("wall_clock", ""),
            signature   = params.get("signature", ""),
        )

        if self._display_callback:
            await self._display_callback(params)

    # ─────────────────────────────────────────────
    # Handlers de sala
    # ─────────────────────────────────────────────

    async def _handle_room_join(self, message: Dict[str, Any]) -> None:
        params    = message.get("params", {})
        room_id   = params.get("room_id", "")
        node_uuid = params.get("node_id", "")
        username  = params.get("username", "")
        peer_ws   = message.get("_peer_ws")

        room = self.rooms.get_room(room_id)
        if not room:
            return

        peer_conn = self.network.get_peer(node_uuid)
        node_id   = peer_conn.node_id if peer_conn else 0

        self.rooms.join_room(room_id, node_uuid, node_id, username, peer_ws)
        await self.rooms.persist_member(room_id, node_uuid)

        election = self._elections.get(room_id)
        if election and peer_ws:
            election.add_peer(node_id, peer_ws, node_uuid)

        # Notifica todos os membros da nova lista
        members_msg = room_members_msg(room_id, room.get_members_list())
        msg_str     = serialize(members_msg)
        for uid, ws in room.get_member_websockets().items():
            try:
                await ws.send(msg_str)
            except Exception:
                pass

        logger.info("%s ingressou na sala %s", username, room.name)

    async def _handle_room_leave(self, message: Dict[str, Any]) -> None:
        params    = message.get("params", {})
        room_id   = params.get("room_id", "")
        node_uuid = params.get("node_id", "")

        self.rooms.leave_room(room_id, node_uuid)

        room = self.rooms.get_room(room_id)
        if room:
            election  = self._elections.get(room_id)
            peer_conn = self.network.get_peer(node_uuid)
            if election and peer_conn:
                election.remove_peer(peer_conn.node_id)

    # ─────────────────────────────────────────────
    # Handlers de eleição
    # ─────────────────────────────────────────────

    async def _handle_election_start(self, message: Dict[str, Any]) -> None:
        params    = message.get("params", {})
        room_id   = params.get("room_id", "")
        sender_id = params.get("sender_id", 0)

        election = self._get_or_create_election(room_id)
        self.broker.start_buffering()
        await election.handle_election_start(sender_id)

    async def _handle_election_ok(self, message: Dict[str, Any]) -> None:
        params       = message.get("params", {})
        room_id      = params.get("room_id", "")
        responder_id = params.get("responder_id", 0)

        election = self._elections.get(room_id)
        if election:
            await election.handle_election_ok(responder_id)

    async def _handle_election_coordinator(self, message: Dict[str, Any]) -> None:
        params      = message.get("params", {})
        room_id     = params.get("room_id", "")
        leader_id   = params.get("leader_id", 0)
        leader_uuid = params.get("leader_uuid", "")

        election = self._get_or_create_election(room_id)
        await election.handle_coordinator(leader_id, leader_uuid)

        room = self.rooms.get_room(room_id)
        if room:
            room.set_leader(leader_uuid, leader_id)
            await self.storage.update_room_leader(room_id, leader_uuid)

        if leader_uuid == self.config.node_uuid:
            self._leader_room = room_id
            self.replication.set_as_leader(room_id)
            self._start_heartbeat(room_id)
        else:
            if self._leader_room == room_id:
                self._leader_room = None
            self.replication.unset_as_leader(room_id)
            self._start_leader_monitor(room_id)

        await self.broker.stop_buffering()

    # ─────────────────────────────────────────────
    # Handlers de heartbeat
    # ─────────────────────────────────────────────

    async def _handle_heartbeat_ping(self, message: Dict[str, Any]) -> None:
        params  = message.get("params", {})
        room_id = params.get("room_id", "")
        self._last_heartbeat[room_id] = time.monotonic()

        peer_ws = message.get("_peer_ws")
        if peer_ws:
            try:
                await peer_ws.send(serialize(
                    heartbeat_pong_msg(self.config.node_uuid, room_id)
                ))
            except Exception:
                pass

    async def _handle_heartbeat_pong(self, message: Dict[str, Any]) -> None:
        params    = message.get("params", {})
        node_uuid = params.get("node_id", "")
        if node_uuid in self.network.peers:
            self.network.peers[node_uuid].update_seen()

    async def _handle_replication_sync(self, message: Dict[str, Any]) -> None:
        peer_ws = message.get("_peer_ws")
        if peer_ws:
            await self.replication.handle_sync_request(message, peer_ws)

    # ─────────────────────────────────────────────
    # Eleição — criação e gestão
    # ─────────────────────────────────────────────

    def _get_or_create_election(self, room_id: str) -> BullyElection:
        """Obtém ou cria instância de eleição para uma sala."""
        if room_id in self._elections:
            return self._elections[room_id]

        room = self.rooms.get_room(room_id)

        async def on_became_leader() -> None:
            self._leader_room = room_id
            self.replication.set_as_leader(room_id)
            self._start_heartbeat(room_id)
            await self.broker.stop_buffering()
            logger.info("Este nó é LÍDER da sala '%s'", room_id)

        async def on_leader_elected(leader_id: int, leader_uuid: str) -> None:
            r = self.rooms.get_room(room_id)
            if r:
                r.set_leader(leader_uuid, leader_id)
            if leader_uuid != self.config.node_uuid:
                if self._leader_room == room_id:
                    self._leader_room = None
                    self.replication.unset_as_leader(room_id)
                self._start_leader_monitor(room_id)

        def is_leader_of_other_room(el: BullyElection) -> bool:
            """Restrição: um nó só pode liderar UMA sala por vez."""
            return (
                self._leader_room is not None
                and self._leader_room != el.room_id
            )

        election = BullyElection(
            node_id                 = self.config.node_id,
            node_uuid               = self.config.node_uuid,
            room_id                 = room_id,
            election_timeout        = self.config.election_timeout,
            on_leader_elected       = on_leader_elected,
            on_became_leader        = on_became_leader,
            is_leader_of_other_room = is_leader_of_other_room,
        )

        if room:
            election.set_peers(
                room.get_peer_map_by_node_id(),
                room.get_uuid_map_by_node_id(),
            )

        self._elections[room_id] = election
        return election

    # ─────────────────────────────────────────────
    # Heartbeat — loops
    # ─────────────────────────────────────────────

    def _start_heartbeat(self, room_id: str) -> None:
        """Inicia envio de heartbeats como líder da sala."""
        # Cancela monitor se existir
        monitor = self._monitor_tasks.get(room_id)
        if monitor:
            monitor.cancel()
            self._monitor_tasks.pop(room_id, None)

        # Cancela heartbeat anterior se existir
        heartbeat = self._heartbeat_tasks.get(room_id)
        if heartbeat:
            heartbeat.cancel()

        self._heartbeat_tasks[room_id] = asyncio.create_task(
            self._heartbeat_loop(room_id)
        )

    async def _heartbeat_loop(self, room_id: str) -> None:
        while True:
            try:
                await asyncio.sleep(self.config.heartbeat_interval)
                room = self.rooms.get_room(room_id)
                if not room:
                    break

                msg_str = serialize(
                    heartbeat_ping_msg(self.config.node_uuid, room_id)
                )
                for uid, ws in room.get_member_websockets().items():
                    if uid == self.config.node_uuid:
                        continue
                    try:
                        await ws.send(msg_str)
                    except Exception:
                        pass
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Erro no heartbeat da sala %s: %s", room_id, e)

    def _start_leader_monitor(self, room_id: str) -> None:
        """Inicia monitoramento do heartbeat do líder (como peer)."""
        task = self._monitor_tasks.get(room_id)
        if task:
            task.cancel()

        self._last_heartbeat[room_id] = time.monotonic()
        self._monitor_tasks[room_id]  = asyncio.create_task(
            self._monitor_leader_loop(room_id)
        )

    async def _monitor_leader_loop(self, room_id: str) -> None:
        while True:
            try:
                await asyncio.sleep(self.config.heartbeat_interval)
                elapsed = time.monotonic() - self._last_heartbeat.get(room_id, 0)

                if elapsed > self.config.suspect_timeout:
                    logger.warning(
                        "Líder da sala '%s' sem heartbeat há %.1fs. Eleição!",
                        room_id, elapsed
                    )
                    election = self._get_or_create_election(room_id)
                    self.broker.start_buffering()
                    await election.start_election()
                    break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Erro no monitor da sala %s: %s", room_id, e)

    # ─────────────────────────────────────────────
    # API pública (usada pelo CLI)
    # ─────────────────────────────────────────────

    async def create_room(self, name: str, destination: str) -> Room:
        """Cria uma nova sala e, se disponível, assume a liderança."""
        room = self.rooms.create_room(
            name             = name,
            destination      = destination,
            creator_uuid     = self.config.node_uuid,
            creator_node_id  = self.config.node_id,
            creator_username = self.config.username,
        )
        await self.rooms.persist_room(room)
        await self.rooms.persist_member(room.room_id, self.config.node_uuid, "OWNER")

        election = self._get_or_create_election(room.room_id)

        if self._leader_room is None:
            # Sem restrição — auto-elege como líder
            await election._declare_victory()
        else:
            logger.info(
                "Sala '%s' criada. Nó já lidera '%s'; aguardando eleição.",
                room.room_id, self._leader_room
            )
        return room

    async def send_message(self, room_id: str, content: str) -> None:
        """Envia mensagem para a sala. Roteia para o líder se necessário."""
        room = self.rooms.get_room(room_id)
        if not room:
            logger.warning("Sala '%s' não encontrada", room_id)
            return

        ts       = await self.clock.tick()
        election = self._elections.get(room_id)

        if election and election.is_leader:
            # Este nó é o líder: processa e distribui diretamente
            msg_id = str(uuid.uuid4())
            await self.storage.save_message(
                msg_id      = msg_id,
                room_id     = room_id,
                sender_id   = self.config.node_uuid,
                sender_name = self.config.username,
                content     = content,
                lamport_ts  = ts,
                wall_clock  = "",
                signature   = "",
            )

            broadcast = chat_broadcast_msg(
                sender_id      = self.config.node_uuid,
                room_id        = room_id,
                content        = content,
                lamport_ts     = ts,
                sender_name    = self.config.username,
                original_msg_id= msg_id,
            )
            msg_str = serialize(broadcast)
            for uid, ws in room.get_member_websockets().items():
                if uid == self.config.node_uuid:
                    continue
                try:
                    await ws.send(msg_str)
                except Exception:
                    pass

            if self._display_callback:
                await self._display_callback({
                    "room_id":     room_id,
                    "sender_name": self.config.username,
                    "content":     content,
                    "timestamp":   ts,
                })
        else:
            # Encaminha para o líder via WebSocket
            if election and election.current_leader_uuid:
                msg = chat_send_msg(
                    sender_id   = self.config.node_uuid,
                    room_id     = room_id,
                    content     = content,
                    lamport_ts  = ts,
                    sender_name = self.config.username,
                )
                success = await self.network.send_to_peer(
                    election.current_leader_uuid, msg
                )
                if not success:
                    logger.warning("Falha ao enviar mensagem ao líder")

    async def join_room(self, room_id: str) -> bool:
        """Ingressa em uma sala existente na rede."""
        if self.rooms.get_room(room_id):
            return True  # já está na sala

        msg = room_join_msg(self.config.node_uuid, room_id, self.config.username)
        for peer_uuid in list(self.network.peers):
            if await self.network.send_to_peer(peer_uuid, msg):
                return True
        return False

    async def shutdown(self) -> None:
        """Encerra o nó graciosamente."""
        self.state        = NodeState.LEAVING
        self._leader_room = None
        logger.info("Encerrando ChatNode...")

        # Notifica saída de todas as salas
        for room_id in list(self.rooms.get_room_ids()):
            await self.network.broadcast(
                room_leave_msg(self.config.node_uuid, room_id)
            )

        # Cancela todas as tasks de controle
        for task in list(self._heartbeat_tasks.values()):
            task.cancel()
        for task in list(self._monitor_tasks.values()):
            task.cancel()

        await self.network.stop()
        await self.storage.close()
        self.state = NodeState.TERMINATED
        logger.info("ChatNode encerrado")