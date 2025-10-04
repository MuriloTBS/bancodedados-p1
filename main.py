from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
import json
from datetime import datetime
from typing import Dict, List
import asyncio

from config import settings
from models import Message, UserPresence, MessageType
from database import redis_service, mongo_service

app = FastAPI(title="Chat App with Redis", version="1.0.0")

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Conexões WebSocket ativas
active_connections: Dict[str, List[WebSocket]] = {}

@app.get("/")
async def root():
    return {"message": "Chat API with Redis Integration"}

@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "redis": "connected" if redis_service.redis.ping() else "disconnected",
        "timestamp": datetime.now()
    }

@app.websocket("/ws/{room}/{username}")
async def websocket_endpoint(websocket: WebSocket, room: str, username: str):
    await websocket.accept()
    
    # Adiciona conexão à lista ativa
    if room not in active_connections:
        active_connections[room] = []
    active_connections[room].append(websocket)
    
    # Atualiza presença
    await redis_service.set_user_presence(username, room)
    
    try:
        # Envia mensagem de entrada do usuário
        system_message = {
            "type": "system",
            "content": f"{username} entrou na sala",
            "timestamp": datetime.now().isoformat(),
            "room": room
        }
        await redis_service.publish_message(room, system_message)
        
        # Envia histórico recente do Redis
        recent_messages = await redis_service.get_recent_messages(room)
        await websocket.send_json({
            "type": "recent_messages",
            "messages": recent_messages
        })
        
        # Envia lista de usuários online
        online_users = await redis_service.get_online_users(room)
        await broadcast_online_users(room, online_users)
        
        # Loop principal de mensagens
        while True:
            data = await websocket.receive_text()
            message_data = json.loads(data)
            
            # Verifica rate limiting
            if not await redis_service.check_rate_limit(username):
                error_msg = {
                    "type": "error",
                    "content": "Rate limit excedido. Aguarde um momento.",
                    "timestamp": datetime.now().isoformat()
                }
                await websocket.send_json(error_msg)
                continue
            
            # Cria objeto de mensagem
            message = Message(
                room=room,
                username=username,
                content=message_data["content"],
                message_type=MessageType.TEXT
            )
            
            # Prepara mensagem para broadcast
            broadcast_message = {
                "type": "message",
                "id": str(message.id),
                "username": message.username,
                "content": message.content,
                "message_type": message.message_type.value,
                "timestamp": message.timestamp.isoformat(),
                "room": message.room
            }
            
            # Salva no MongoDB (persistência durável)
            await mongo_service.save_message(broadcast_message)
            
            # Adiciona ao cache Redis (armazenamento quente)
            await redis_service.add_recent_message(room, broadcast_message)
            
            # Publica via Redis Pub/Sub
            await redis_service.publish_message(room, broadcast_message)
            
            # Atualiza presença
            await redis_service.set_user_presence(username, room)
            
    except WebSocketDisconnect:
        # Remove conexão
        active_connections[room].remove(websocket)
        if not active_connections[room]:
            del active_connections[room]
        
        # Remove presença
        await redis_service.remove_user_presence(username, room)
        
        # Mensagem de saída
        system_message = {
            "type": "system",
            "content": f"{username} saiu da sala",
            "timestamp": datetime.now().isoformat(),
            "room": room
        }
        await redis_service.publish_message(room, system_message)
        
        # Atualiza lista de usuários online
        online_users = await redis_service.get_online_users(room)
        await broadcast_online_users(room, online_users)

async def broadcast_online_users(room: str, online_users: List[str]):
    """Broadcast lista de usuários online"""
    message = {
        "type": "online_users",
        "users": online_users,
        "timestamp": datetime.now().isoformat()
    }
    await redis_service.publish_message(room, message)

# Background task para consumir mensagens do Redis Pub/Sub
async def redis_message_consumer():
    """Consome mensagens do Redis Pub/Sub e envia para WebSockets"""
    while True:
        try:
            for room in list(active_connections.keys()):
                pubsub = await redis_service.subscribe_to_room(room)
                for message in pubsub.listen():
                    if message['type'] == 'message':
                        data = json.loads(message['data'])
                        
                        # Envia para todos os WebSockets conectados na sala
                        if room in active_connections:
                            for connection in active_connections[room]:
                                try:
                                    await connection.send_json(data)
                                except:
                                    # Remove conexões problemáticas
                                    active_connections[room].remove(connection)
        except Exception as e:
            print(f"Erro no consumer Redis: {e}")
            await asyncio.sleep(1)

@app.on_event("startup")
async def startup_event():
    # Inicia consumer do Redis em background
    asyncio.create_task(redis_message_consumer())

# API REST para informações adicionais
@app.get("/api/rooms/{room}/users")
async def get_online_users(room: str):
    users = await redis_service.get_online_users(room)
    return {"room": room, "online_users": users}

@app.get("/api/rate-limit/{username}")
async def get_rate_limit_info(username: str):
    info = await redis_service.get_rate_limit_info(username)
    return info

@app.get("/api/rooms/{room}/history")
async def get_room_history(room: str, limit: int = 50):
    history = await mongo_service.get_room_history(room, limit)
    return {"room": room, "history": history}

# Frontend simples para teste
@app.get("/chat/{room}", response_class=HTMLResponse)
async def chat_page(room: str):
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>Chat - {room}</title>
        <style>
            body {{ font-family: Arial, sans-serif; margin: 20px; }}
            #messages {{ border: 1px solid #ccc; padding: 10px; height: 400px; overflow-y: scroll; margin-bottom: 10px; }}
            #messageInput {{ width: 70%; padding: 5px; }}
            #onlineUsers {{ border: 1px solid #ccc; padding: 10px; margin-left: 10px; }}
            .container {{ display: flex; }}
            .chat-area {{ flex: 3; }}
            .sidebar {{ flex: 1; }}
            .system-message {{ color: #666; font-style: italic; }}
            .user-message {{ margin: 5px 0; }}
        </style>
    </head>
    <body>
        <h1>Sala: {room}</h1>
        <div class="container">
            <div class="chat-area">
                <div id="messages"></div>
                <input type="text" id="messageInput" placeholder="Digite sua mensagem...">
                <button onclick="sendMessage()">Enviar</button>
            </div>
            <div class="sidebar">
                <h3>Usuários Online</h3>
                <div id="onlineUsers"></div>
                <div id="rateLimitInfo"></div>
            </div>
        </div>

        <script>
            const room = '{room}';
            const username = 'User_' + Math.floor(Math.random() * 1000);
            let ws = new WebSocket(`ws://localhost:8000/ws/${{room}}/${{username}}`);
            
            ws.onmessage = function(event) {{
                const data = JSON.parse(event.data);
                
                if (data.type === 'recent_messages') {{
                    data.messages.forEach(msg => displayMessage(msg));
                }} else if (data.type === 'online_users') {{
                    document.getElementById('onlineUsers').innerHTML = 
                        data.users.map(user => `<div>• ${user}</div>`).join('');
                }} else if (data.type === 'message' || data.type === 'system') {{
                    displayMessage(data);
                }}
            }};
            
            function displayMessage(msg) {{
                const messagesDiv = document.getElementById('messages');
                const messageDiv = document.createElement('div');
                messageDiv.className = msg.type === 'system' ? 'system-message' : 'user-message';
                
                if (msg.type === 'system') {{
                    messageDiv.textContent = `⚡ ${{msg.content}}`;
                }} else {{
                    const time = new Date(msg.timestamp).toLocaleTimeString();
                    messageDiv.textContent = `[${{time}}] ${{msg.username}}: ${{msg.content}}`;
                }}
                
                messagesDiv.appendChild(messageDiv);
                messagesDiv.scrollTop = messagesDiv.scrollHeight;
            }}
            
            function sendMessage() {{
                const input = document.getElementById('messageInput');
                const content = input.value.trim();
                
                if (content) {{
                    ws.send(JSON.stringify({{ content: content }}));
                    input.value = '';
                }}
            }}
            
            document.getElementById('messageInput').addEventListener('keypress', function(e) {{
                if (e.key === 'Enter') {{
                    sendMessage();
                }}
            }});
            
            // Atualizar informações de rate limit periodicamente
            setInterval(async () => {{
                const response = await fetch(`/api/rate-limit/${{username}}`);
                const info = await response.json();
                document.getElementById('rateLimitInfo').innerHTML = 
                    `Rate Limit: ${{info.requests}}/${{info.limit}}<br>Reset: ${{info.reset_time}}s`;
            }}, 5000);
        </script>
    </body>
    </html>
    """