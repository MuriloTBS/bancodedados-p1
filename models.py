from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional
from enum import Enum

class MessageType(str, Enum):
    TEXT = "text"
    IMAGE = "image"
    SYSTEM = "system"

class Message(BaseModel):
    id: Optional[str] = None
    room: str
    username: str
    content: str
    message_type: MessageType = MessageType.TEXT
    timestamp: datetime = Field(default_factory=datetime.now)

class UserPresence(BaseModel):
    username: str
    room: str
    last_seen: datetime = Field(default_factory=datetime.now)
    online: bool = True

class RateLimitInfo(BaseModel):
    requests: int
    reset_time: int
    limit: int
    