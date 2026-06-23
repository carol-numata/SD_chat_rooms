"""
WebGateway — ponte entre o navegador e o ChatNode.

Funciona como um substituto direto do ChatCLI: em vez de ler o terminal
e desenhar com Rich, recebe comandos JSON de um cliente web e empurra
eventos de volta. Usa apenas a API pública do ChatNode (a mesma que o
ChatCLI usa), então funciona desde que o CLI funcione.

Protocolo (navegador → gateway), JSON por mensagem WebSocket:
    {"cmd": "hello"}
    {"cmd": "create_room", "name": "...", "destination": "..."}
    {"cmd": "join_room",   "room_id": "..."}
    {"cmd": "switch_room", "room_id": "..."}
    {"cmd": "leave_room",  "room_id": "..."}
    {"cmd": "send",        "room_id": "...", "content": "..."}
    {"cmd": "history",     "room_id": "..."}
    {"cmd": "members",     "room_id": "..."}

Eventos (gateway → navegador):
    {"type": "state",   ...}     # telemetria: lamport, peers, estado, líder
    {"type": "rooms",   "rooms": [...]}
    {"type": "joined",  "room_id": "..."}
    {"type": "history", "room_id": "...", "messages": [...]}
    {"type": "message", "room_id": "...", "sender_name": "...", ...}
    {"type": "members", "room_id": "...", "members": [...]}
    {"type": "toast",   "kind": "...", "text": "..."}
    {"type": "error",   "message": "..."}
"""

import asyncio
import json
import logging

import websockets
from websockets.server import serve

logger = logging.getLogger(__name__)


class WebGateway:
    def __init__(self, node, web_host: str = "0.0.0.0", web_port: int = 8080,
                 telemetry_interval: float = 1.0):
        self.node = node
        self.web_host = web_host
        self.web_port = web_port
        self.telemetry_interval = telemetry_interval

        self._clients = set()
        self._server = None
        # Modelo de um usuário/navegador por nó: sala ativa compartilhada.
        self.current_room = ""

        # Recebe mensagens de chat do nó (peers e eco do líder).
        self.node.set_display_callback(self._on_chat_message)

    # ─────────────────────────────────────────────
    # Ciclo de vida
    # ─────────────────────────────────────────────

    async def start(self) -> None:
        """Sobe o servidor WebSocket para navegadores e a telemetria."""
        self._server = await serve(
            self._handle_client, self.web_host, self.web_port, max_size=2 ** 20
        )
        logger.info(
            "Web gateway pronto em ws://%s:%d (abra o frontend e conecte)",
            self.web_host, self.web_port,
        )
        asyncio.create_task(self._telemetry_loop())
        await self._server.wait_closed()

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    # ─────────────────────────────────────────────
    # Conexões de navegador
    # ─────────────────────────────────────────────

    async def _handle_client(self, ws) -> None:
        self._clients.add(ws)
        logger.info("Navegador conectado (%d cliente(s))", len(self._clients))
        try:
            await self._send(ws, self._state_event())
            await self._send(ws, self._rooms_event())
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                await self._dispatch(ws, msg)
        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            logger.debug("Erro com cliente web: %s", e)
        finally:
            self._clients.discard(ws)
            logger.info("Navegador desconectou (%d restante(s))", len(self._clients))

    async def _dispatch(self, ws, msg: dict) -> None:
        cmd = msg.get("cmd", "")
        try:
            if cmd == "hello":
                await self._send(ws, self._state_event())
                await self._send(ws, self._rooms_event())

            elif cmd == "create_room":
                name = (msg.get("name") or "").strip()
                dest = (msg.get("destination") or "").strip()
                if not name or not dest:
                    await self._send(ws, {"type": "error",
                                          "message": "informe nome e destino"})
                    return
                room = await self.node.create_room(name, dest)
                self.current_room = getattr(room, "room_id", "")
                await self._broadcast(self._rooms_event())
                await self._send(ws, {"type": "joined", "room_id": self.current_room})
                await self._broadcast({"type": "toast", "kind": "amber",
                                       "text": "sala criada — você lidera"})

            elif cmd == "join_room":
                rid = msg.get("room_id", "")
                ok = await self.node.join_room(rid)
                if ok:
                    self.current_room = rid
                    await self._send(ws, {"type": "joined", "room_id": rid})
                    await self._push_history(ws, rid)
                    await self._broadcast(self._rooms_event())
                else:
                    await self._send(ws, {"type": "error",
                                          "message": "nenhum peer conhece essa sala ainda"})

            elif cmd == "switch_room":
                self.current_room = msg.get("room_id", "")
                await self._push_history(ws, self.current_room)

            elif cmd == "leave_room":
                rid = msg.get("room_id", "")
                self.node.rooms.leave_room(rid, self.node.config.node_uuid)
                if self.current_room == rid:
                    self.current_room = ""
                await self._broadcast(self._rooms_event())

            elif cmd == "send":
                rid = msg.get("room_id", "") or self.current_room
                content = (msg.get("content") or "").strip()
                if rid and content:
                    await self.node.send_message(rid, content)
                    # Eco local: como peer não-líder, o líder NÃO devolve a
                    # própria mensagem ao remetente — então mostramos aqui,
                    # igual ao ChatCLI._send_message faz no terminal.
                    await self._broadcast({
                        "type": "message",
                        "room_id": rid,
                        "sender_id": self.node.config.node_uuid,
                        "sender_name": self.node.config.username,
                        "content": content,
                        "timestamp": self._lamport(),
                        "mine": True,
                    })

            elif cmd == "history":
                await self._push_history(ws, msg.get("room_id", "") or self.current_room)

            elif cmd == "members":
                rid = msg.get("room_id", "") or self.current_room
                await self._send(ws, self._members_event(rid))

        except Exception as e:
            logger.warning("Erro no comando '%s': %s", cmd, e)
            await self._send(ws, {"type": "error", "message": str(e)})

    # ─────────────────────────────────────────────
    # Callback de chat vindo do nó
    # ─────────────────────────────────────────────

    async def _on_chat_message(self, params: dict) -> None:
        """Chamado pelo broker em chat.broadcast / eco do líder."""
        sender = params.get("sender_name", "")
        # Própria mensagem já foi ecoada no comando 'send'; evita duplicar.
        if sender == self.node.config.username:
            return
        await self._broadcast({
            "type": "message",
            "room_id": params.get("room_id", ""),
            "sender_id": params.get("sender_id", ""),
            "sender_name": sender,
            "content": params.get("content", ""),
            "timestamp": params.get("timestamp", 0),
            "mine": False,
        })

    # ─────────────────────────────────────────────
    # Telemetria periódica
    # ─────────────────────────────────────────────

    async def _telemetry_loop(self) -> None:
        tick = 0
        while True:
            try:
                await asyncio.sleep(self.telemetry_interval)
                tick += 1
                if not self._clients:
                    continue
                await self._broadcast(self._state_event())
                if tick % 2 == 0:
                    await self._broadcast(self._rooms_event())
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug("Erro na telemetria: %s", e)

    # ─────────────────────────────────────────────
    # Construção de eventos (lê apenas atributos públicos do nó)
    # ─────────────────────────────────────────────

    def _lamport(self) -> int:
        try:
            return int(self.node.clock.value)
        except Exception:
            return 0

    def _state_event(self) -> dict:
        n = self.node
        cfg = n.config

        is_leader = False
        electing = False
        el = (getattr(n, "_elections", {}) or {}).get(self.current_room)
        if el is not None:
            is_leader = bool(getattr(el, "is_leader", False))
            electing = bool(getattr(el, "election_in_progress", False))

        return {
            "type": "state",
            "node": {
                "uuid": cfg.node_uuid,
                "node_id": cfg.node_id,
                "username": cfg.username,
                "port": cfg.port,
            },
            "state": getattr(n.state, "name", str(n.state)),
            "lamport": self._lamport(),
            "current_room": self.current_room,
            "is_leader_current": is_leader,
            "electing": electing,
            "leader_room": getattr(n, "_leader_room", None) or "",
            "peers": self._peers(),
        }

    def _peers(self) -> list:
        out = []
        for uid, conn in (getattr(self.node.network, "peers", {}) or {}).items():
            status = getattr(conn, "status", None)
            status_val = getattr(status, "value", "alive") if status else "alive"
            out.append({
                "uuid": uid,
                "node_id": getattr(conn, "node_id", 0),
                "username": getattr(conn, "username", "unknown"),
                "status": status_val,
            })
        return out

    def _rooms_event(self) -> dict:
        rooms = []
        try:
            directory = self.node.rooms.get_directory()
        except Exception:
            directory = []
        for r in directory:
            rooms.append({
                "room_id": r.get("room_id", ""),
                "name": r.get("name", ""),
                "destination": r.get("destination", ""),
                "member_count": r.get("member_count", len(r.get("members", []))),
                "leader_uuid": r.get("leader_uuid"),
                "leader_id": r.get("leader_id"),
                "members": r.get("members", []),
            })
        return {
            "type": "rooms",
            "rooms": rooms,
            "current_room": self.current_room,
            "my_uuid": self.node.config.node_uuid,
        }

    def _members_event(self, room_id: str) -> dict:
        room = self.node.rooms.get_room(room_id) if room_id else None
        if not room:
            return {"type": "members", "room_id": room_id,
                    "members": [], "leader_uuid": None}
        return {
            "type": "members",
            "room_id": room_id,
            "members": room.get_members_list(),
            "leader_uuid": getattr(room, "leader_uuid", None),
        }

    async def _push_history(self, ws, room_id: str) -> None:
        if not room_id:
            return
        try:
            msgs = await self.node.storage.get_messages(room_id, limit=100)
        except Exception:
            msgs = []
        my_uuid = self.node.config.node_uuid
        out = [{
            "sender_id": m.get("sender_id", ""),
            "sender_name": m.get("sender_name", ""),
            "content": m.get("content", ""),
            "timestamp": m.get("lamport_ts", 0),
            "mine": m.get("sender_id", "") == my_uuid,
        } for m in msgs]
        await self._send(ws, {"type": "history", "room_id": room_id, "messages": out})

    # ─────────────────────────────────────────────
    # Envio
    # ─────────────────────────────────────────────

    async def _send(self, ws, obj: dict) -> None:
        try:
            await ws.send(json.dumps(obj, ensure_ascii=False))
        except Exception:
            self._clients.discard(ws)

    async def _broadcast(self, obj: dict) -> None:
        if not self._clients:
            return
        data = json.dumps(obj, ensure_ascii=False)
        for ws in list(self._clients):
            try:
                await ws.send(data)
            except Exception:
                self._clients.discard(ws)
