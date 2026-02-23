"""
MCP Server - FastAPI Application
Main entry point for the chatbot API
"""
from fastapi import FastAPI, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
import uvicorn
import redis.asyncio as redis
from kafka import KafkaProducer
import json
import logging
from datetime import datetime
import uuid

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title="Chatbot MCP Server",
    description="Multi-Agent Chatbot API with CrewAI Integration",
    version="1.0.0"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Redis client (for caching and sessions)
redis_client = None

# Kafka producer (for message broker)
kafka_producer = None


# ============== Models ==============
class ChatRequest(BaseModel):
    message: str
    session_id: Optional[str] = None
    context: Optional[dict] = None


class ChatResponse(BaseModel):
    response: str
    session_id: str
    task_id: str
    timestamp: str


class TaskStatus(BaseModel):
    task_id: str
    status: str
    result: Optional[str] = None
    created_at: str
    completed_at: Optional[str] = None


# ============== Dependencies ==============
async def get_redis():
    """Get Redis connection"""
    return redis_client


async def get_kafka():
    """Get Kafka producer"""
    return kafka_producer


# ============== Startup/Shutdown ==============
@app.on_event("startup")
async def startup_event():
    """Initialize connections on startup"""
    global redis_client, kafka_producer
    
    try:
        # Initialize Redis
        redis_client = await redis.from_url(
            "redis://localhost:6379",
            encoding="utf-8",
            decode_responses=True
        )
        logger.info("✅ Redis connected successfully")
        
        # Initialize Kafka Producer
        kafka_producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        logger.info("✅ Kafka producer initialized successfully")
        
    except Exception as e:
        logger.error(f"❌ Error during startup: {e}")


@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on shutdown"""
    global redis_client, kafka_producer
    
    if redis_client:
        await redis_client.close()
        logger.info("Redis connection closed")
    
    if kafka_producer:
        kafka_producer.close()
        logger.info("Kafka producer closed")


# ============== Routes ==============
@app.get("/")
async def root():
    """Health check endpoint"""
    return {
        "service": "MCP Server",
        "status": "running",
        "version": "1.0.0",
        "timestamp": datetime.utcnow().isoformat()
    }


@app.get("/health")
async def health_check():
    """Detailed health check"""
    health_status = {
        "api": "healthy",
        "redis": "unknown",
        "kafka": "unknown",
        "timestamp": datetime.utcnow().isoformat()
    }
    
    # Check Redis
    try:
        await redis_client.ping()
        health_status["redis"] = "healthy"
    except Exception as e:
        health_status["redis"] = f"unhealthy: {str(e)}"
    
    # Check Kafka
    try:
        if kafka_producer:
            health_status["kafka"] = "healthy"
    except Exception as e:
        health_status["kafka"] = f"unhealthy: {str(e)}"
    
    return health_status


@app.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest, redis_conn=Depends(get_redis)):
    """
    Process chat message and route to CrewAI worker via Kafka
    """
    try:
        # Generate session ID if not provided
        session_id = request.session_id or str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        
        # Store session in Redis
        session_key = f"session:{session_id}"
        await redis_conn.hset(
            session_key,
            mapping={
                "last_message": request.message,
                "last_updated": datetime.utcnow().isoformat(),
                "task_id": task_id
            }
        )
        await redis_conn.expire(session_key, 3600)  # 1 hour TTL
        
        # Prepare message for Kafka
        kafka_message = {
            "task_id": task_id,
            "session_id": session_id,
            "message": request.message,
            "context": request.context or {},
            "timestamp": datetime.utcnow().isoformat()
        }
        
        # Send to Kafka topic for CrewAI processing
        if kafka_producer:
            kafka_producer.send('chat-requests', value=kafka_message)
            kafka_producer.flush()
            logger.info(f"Message sent to Kafka: task_id={task_id}")
        
        # Store task status in Redis
        task_key = f"task:{task_id}"
        await redis_conn.hset(
            task_key,
            mapping={
                "status": "pending",
                "session_id": session_id,
                "created_at": datetime.utcnow().isoformat()
            }
        )
        await redis_conn.expire(task_key, 3600)
        
        return ChatResponse(
            response="Task accepted and being processed by AI agents",
            session_id=session_id,
            task_id=task_id,
            timestamp=datetime.utcnow().isoformat()
        )
        
    except Exception as e:
        logger.error(f"Error in chat endpoint: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/task/{task_id}", response_model=TaskStatus)
async def get_task_status(task_id: str, redis_conn=Depends(get_redis)):
    """
    Get the status of a task
    """
    try:
        task_key = f"task:{task_id}"
        task_data = await redis_conn.hgetall(task_key)
        
        if not task_data:
            raise HTTPException(status_code=404, detail="Task not found")
        
        return TaskStatus(
            task_id=task_id,
            status=task_data.get("status", "unknown"),
            result=task_data.get("result"),
            created_at=task_data.get("created_at"),
            completed_at=task_data.get("completed_at")
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting task status: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/session/{session_id}")
async def get_session(session_id: str, redis_conn=Depends(get_redis)):
    """
    Get session information
    """
    try:
        session_key = f"session:{session_id}"
        session_data = await redis_conn.hgetall(session_key)
        
        if not session_data:
            raise HTTPException(status_code=404, detail="Session not found")
        
        return {
            "session_id": session_id,
            **session_data
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting session: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
