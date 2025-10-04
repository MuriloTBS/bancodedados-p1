import redis
from motor.motor_asyncio import AsyncIOMotorClient
from config import settings
import json
from datetime import datetime
from typing import List, Optional

class RedisService:
    def __init__(self):
        self.redis = redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            password=settings.redis_password,
            decode_responses=True
        )
        self.pubsub = self.redis.pubsub()
    
    async def add_recent_message(self, room: str, message: dict):
        """Adiciona mensagem à lista de mensagens recentes"""
        key = f"chat:{room}:recent"
        message_str = json.dumps(message, default=str)
        
        # Adiciona no início da lista e mantém apenas as últimas N mensagens
        pipeline = self.redis.pipeline()
        pipeline.lpush(key, message_str)
        pipeline.ltrim(key, 0, settings.recent_messages_limit - 1)
        pipeline.execute()
    
    async def get_recent_messages(self, room: str) -> List[dict]:
        """Recupera mensagens recentes do cache"""
        key = f"chat:{room}:recent"
        messages = self.redis.lrange(key, 0, -1)
        return [json.loads(msg) for msg in messages]
    
    async def set_user_presence(self, username: str, room: str):
        """Marca usuário como online"""
        key = f"presence:{room}:{username}"
        self.redis.setex(key, 300, "online")  # 5 minutos de TTL
    
    async def remove_user_presence(self, username: str, room: str):
        """Remove usuário da lista de presença"""
        key = f"presence:{room}:{username}"
        self.redis.delete(key)
    
    async def get_online_users(self, room: str) -> List[str]:
        """Lista usuários online na sala"""
        pattern = f"presence:{room}:*"
        keys = self.redis.keys(pattern)
        return [key.split(":")[-1] for key in keys]
    
    async def check_rate_limit(self, username: str) -> bool:
        """Verifica rate limiting para usuário"""
        key = f"rate_limit:{username}"
        current = self.redis.get(key)
        
        if current is None:
            self.redis.setex(key, settings.rate_limit_window, 1)
            return True
        
        if int(current) < settings.rate_limit_requests:
            self.redis.incr(key)
            return True
        
        return False
    
    async def get_rate_limit_info(self, username: str) -> dict:
        """Retorna informações do rate limit"""
        key = f"rate_limit:{username}"
        current = self.redis.get(key) or 0
        ttl = self.redis.ttl(key)
        
        return {
            "requests": int(current),
            "reset_time": ttl,
            "limit": settings.rate_limit_requests
        }
    
    async def publish_message(self, room: str, message: dict):
        """Publica mensagem no canal Pub/Sub"""
        channel = f"chat:{room}"
        self.redis.publish(channel, json.dumps(message, default=str))
    
    async def subscribe_to_room(self, room: str):
        """Inscreve no canal da sala"""
        channel = f"chat:{room}"
        self.pubsub.subscribe(channel)
        return self.pubsub

class MongoDBService:
    def __init__(self):
        self.client = AsyncIOMotorClient(settings.mongodb_url)
        self.db = self.client[settings.mongodb_dbname]
        self.messages = self.db.messages
        self.rooms = self.db.rooms
    
    async def save_message(self, message: dict):
        """Salva mensagem no MongoDB"""
        result = await self.messages.insert_one(message)
        return result.inserted_id
    
    async def get_room_history(self, room: str, limit: int = 100):
        """Recupera histórico da sala"""
        cursor = self.messages.find({"room": room}).sort("timestamp", -1).limit(limit)
        messages = await cursor.to_list(length=limit)
        return list(reversed(messages))  # Ordena do mais antigo para o mais recente

# Instâncias globais
redis_service = RedisService()
mongo_service = MongoDBService()