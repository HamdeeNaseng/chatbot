"""
CrewAI Worker - Consumes messages from Kafka and orchestrates AI agents
"""
from crewai import Agent, Task, Crew, Process
from kafka import KafkaConsumer
import redis.asyncio as redis
import asyncio
import json
import logging
import os
from datetime import datetime
from langchain_openai import ChatOpenAI
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize OpenAI model
llm = ChatOpenAI(
    model=os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
    api_key=os.getenv("OPENAI_API_KEY")
)


class ChatbotWorker:
    """CrewAI Worker that processes chat requests"""
    
    def __init__(self):
        self.redis_client = None
        self.kafka_consumer = None
        self.running = False
        
    async def initialize(self):
        """Initialize Redis and Kafka connections"""
        try:
            # Initialize Redis
            self.redis_client = await redis.from_url(
                "redis://localhost:6379",
                encoding="utf-8",
                decode_responses=True
            )
            logger.info("✅ Redis connected successfully")
            
            # Initialize Kafka Consumer (runs in separate thread)
            self.kafka_consumer = KafkaConsumer(
                'chat-requests',
                bootstrap_servers=['localhost:9092'],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id='crewai-workers',
                auto_offset_reset='latest',
                enable_auto_commit=True
            )
            logger.info("✅ Kafka consumer initialized successfully")
            
        except Exception as e:
            logger.error(f"❌ Error during initialization: {e}")
            raise
    
    def create_agents(self):
        """Create AI agents for different tasks"""
        
        # Researcher Agent
        researcher = Agent(
            role='Research Specialist',
            goal='Find accurate and relevant information to answer user queries',
            backstory="""You are an expert researcher with years of experience 
            in gathering and analyzing information from various sources. You excel 
            at finding accurate, relevant, and up-to-date information.""",
            verbose=True,
            allow_delegation=False,
            llm=llm
        )
        
        # Analyst Agent
        analyst = Agent(
            role='Data Analyst',
            goal='Analyze information and provide insights',
            backstory="""You are a skilled data analyst who can process complex 
            information and extract meaningful insights. You're excellent at 
            identifying patterns and drawing conclusions.""",
            verbose=True,
            allow_delegation=False,
            llm=llm
        )
        
        # Writer Agent
        writer = Agent(
            role='Content Writer',
            goal='Create clear, engaging, and helpful responses',
            backstory="""You are a talented writer who specializes in creating 
            clear, concise, and engaging content. You excel at explaining complex 
            topics in an easy-to-understand manner.""",
            verbose=True,
            allow_delegation=False,
            llm=llm
        )
        
        return researcher, analyst, writer
    
    def create_tasks(self, message: str, researcher, analyst, writer):
        """Create tasks for the agents"""
        
        # Research Task
        research_task = Task(
            description=f"""Research and gather information about: {message}
            Focus on finding accurate and relevant information.""",
            expected_output="A comprehensive research summary with key findings",
            agent=researcher
        )
        
        # Analysis Task
        analysis_task = Task(
            description=f"""Analyze the research findings and extract insights 
            relevant to the user's query: {message}""",
            expected_output="An analytical summary with key insights",
            agent=analyst
        )
        
        # Writing Task
        writing_task = Task(
            description=f"""Based on the research and analysis, create a clear 
            and helpful response to: {message}
            Make it engaging and easy to understand.""",
            expected_output="A well-written, clear, and helpful response",
            agent=writer
        )
        
        return [research_task, analysis_task, writing_task]
    
    async def process_message(self, message_data: dict):
        """Process a single message using CrewAI"""
        task_id = message_data.get('task_id')
        session_id = message_data.get('session_id')
        user_message = message_data.get('message')
        
        logger.info(f"Processing task: {task_id}")
        
        try:
            # Update task status to processing
            await self.update_task_status(task_id, "processing")
            
            # Create agents
            researcher, analyst, writer = self.create_agents()
            
            # Create tasks
            tasks = self.create_tasks(user_message, researcher, analyst, writer)
            
            # Create crew
            crew = Crew(
                agents=[researcher, analyst, writer],
                tasks=tasks,
                process=Process.sequential,
                verbose=True
            )
            
            # Execute the crew
            logger.info(f"Starting CrewAI execution for task: {task_id}")
            result = crew.kickoff()
            
            # Store result
            await self.update_task_status(
                task_id, 
                "completed", 
                result=str(result)
            )
            
            logger.info(f"✅ Task completed: {task_id}")
            
        except Exception as e:
            logger.error(f"❌ Error processing task {task_id}: {e}")
            await self.update_task_status(
                task_id,
                "failed",
                result=f"Error: {str(e)}"
            )
    
    async def update_task_status(self, task_id: str, status: str, result: str = None):
        """Update task status in Redis"""
        task_key = f"task:{task_id}"
        update_data = {
            "status": status,
            "updated_at": datetime.utcnow().isoformat()
        }
        
        if result:
            update_data["result"] = result
        
        if status in ["completed", "failed"]:
            update_data["completed_at"] = datetime.utcnow().isoformat()
        
        await self.redis_client.hset(task_key, mapping=update_data)
    
    async def run(self):
        """Main worker loop"""
        await self.initialize()
        self.running = True
        
        logger.info("🚀 CrewAI Worker started, waiting for messages...")
        
        try:
            # Process messages from Kafka
            for message in self.kafka_consumer:
                if not self.running:
                    break
                
                message_data = message.value
                logger.info(f"Received message: {message_data}")
                
                # Process the message
                await self.process_message(message_data)
                
        except KeyboardInterrupt:
            logger.info("Worker interrupted by user")
        except Exception as e:
            logger.error(f"Error in worker loop: {e}")
        finally:
            await self.cleanup()
    
    async def cleanup(self):
        """Cleanup resources"""
        self.running = False
        
        if self.kafka_consumer:
            self.kafka_consumer.close()
            logger.info("Kafka consumer closed")
        
        if self.redis_client:
            await self.redis_client.close()
            logger.info("Redis connection closed")


async def main():
    """Main entry point"""
    worker = ChatbotWorker()
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
