import os
import json
import redis
from datetime import datetime
from config import settings

def backup_redis_data():
    """Faz backup dos dados do Redis para arquivo JSON"""
    r = redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=settings.redis_db,
        password=settings.redis_password,
        decode_responses=True
    )
    
    backup_data = {}
    
    # Itera por todas as chaves
    for key in r.scan_iter("*"):
        key_type = r.type(key)
        ttl = r.ttl(key)
        
        if key_type == "string":
            value = r.get(key)
        elif key_type == "list":
            value = r.lrange(key, 0, -1)
        elif key_type == "set":
            value = list(r.smembers(key))
        elif key_type == "zset":
            value = r.zrange(key, 0, -1, withscores=True)
        else:
            value = f"Unsupported type: {key_type}"
        
        backup_data[key] = {
            "type": key_type,
            "ttl": ttl,
            "value": value
        }
    
    # Salva backup
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"redis_backup_{timestamp}.json"
    
    with open(filename, 'w', encoding='utf-8') as f:
        json.dump(backup_data, f, ensure_ascii=False, indent=2)
    
    print(f"Backup salvo em: {filename}")
    return filename

if __name__ == "__main__":
    backup_redis_data()