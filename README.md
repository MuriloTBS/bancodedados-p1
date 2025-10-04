# Chat App com FastAPI, WebSockets, MongoDB e Redis

Sistema de chat em tempo real com múltiplas salas, integrando Redis para cache, rate limiting e pub/sub.

## Funcionalidades

- ✅ Mensagens em tempo real com WebSockets
- ✅ Cache de últimas 50 mensagens por sala no Redis
- ✅ Rate limiting por usuário
- ✅ Presença online com TTL
- ✅ Pub/Sub para distribuição de mensagens
- ✅ Persistência durável no MongoDB
- ✅ Múltiplas salas de chat
- ✅ Interface web simples

## Arquitetura

- **FastAPI**: API principal e WebSockets
- **Redis**: Cache, Pub/Sub, Rate Limiting, Presença
- **MongoDB**: Armazenamento persistente
- **Docker**: Containerização

## Como executar

1. **Clone o repositório**:
```bash
git clone <url-do-repositorio>
cd chat-app