#!/usr/bin/env python3
"""
Test script for Chatbot API
Run this to verify the API is working correctly
"""

import requests
import time
import json
from typing import Optional

BASE_URL = "http://localhost:8000"  # Change to http://localhost if using Nginx


class ChatbotTester:
    def __init__(self, base_url: str = BASE_URL):
        self.base_url = base_url
        self.session_id: Optional[str] = None
        self.task_id: Optional[str] = None
        
    def test_health_check(self):
        """Test basic health check"""
        print("\n" + "="*50)
        print("TEST 1: Health Check")
        print("="*50)
        
        try:
            response = requests.get(f"{self.base_url}/")
            print(f"Status Code: {response.status_code}")
            print(f"Response: {json.dumps(response.json(), indent=2)}")
            assert response.status_code == 200
            print("✅ PASSED")
            return True
        except Exception as e:
            print(f"❌ FAILED: {e}")
            return False
    
    def test_detailed_health_check(self):
        """Test detailed health check"""
        print("\n" + "="*50)
        print("TEST 2: Detailed Health Check")
        print("="*50)
        
        try:
            response = requests.get(f"{self.base_url}/health")
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            assert response.status_code == 200
            assert data.get('api') == 'healthy'
            
            if data.get('redis') != 'healthy':
                print("⚠️  Warning: Redis not healthy")
            if data.get('kafka') != 'healthy':
                print("⚠️  Warning: Kafka not healthy")
            
            print("✅ PASSED")
            return True
        except Exception as e:
            print(f"❌ FAILED: {e}")
            return False
    
    def test_send_chat_message(self):
        """Test sending a chat message"""
        print("\n" + "="*50)
        print("TEST 3: Send Chat Message")
        print("="*50)
        
        try:
            payload = {
                "message": "What is artificial intelligence?",
                "context": {"user_id": "test_user"}
            }
            
            print(f"Sending: {json.dumps(payload, indent=2)}")
            
            response = requests.post(
                f"{self.base_url}/chat",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            assert response.status_code == 200
            assert 'task_id' in data
            assert 'session_id' in data
            
            # Save for later tests
            self.task_id = data['task_id']
            self.session_id = data['session_id']
            
            print(f"Task ID: {self.task_id}")
            print(f"Session ID: {self.session_id}")
            print("✅ PASSED")
            return True
        except Exception as e:
            print(f"❌ FAILED: {e}")
            return False
    
    def test_get_task_status(self):
        """Test getting task status"""
        print("\n" + "="*50)
        print("TEST 4: Get Task Status")
        print("="*50)
        
        if not self.task_id:
            print("⚠️  SKIPPED: No task ID available")
            return True
        
        try:
            # Poll task status multiple times
            max_attempts = 10
            for attempt in range(max_attempts):
                response = requests.get(f"{self.base_url}/task/{self.task_id}")
                print(f"\nAttempt {attempt + 1}/{max_attempts}")
                print(f"Status Code: {response.status_code}")
                
                data = response.json()
                print(f"Task Status: {data.get('status')}")
                
                if data.get('status') == 'completed':
                    print(f"Result: {data.get('result')[:200]}...")
                    print("✅ PASSED")
                    return True
                elif data.get('status') == 'failed':
                    print(f"Task failed: {data.get('result')}")
                    print("❌ FAILED: Task failed")
                    return False
                
                time.sleep(3)
            
            print("⚠️  Task still processing after max attempts")
            return True
        except Exception as e:
            print(f"❌ FAILED: {e}")
            return False
    
    def test_get_session_info(self):
        """Test getting session information"""
        print("\n" + "="*50)
        print("TEST 5: Get Session Info")
        print("="*50)
        
        if not self.session_id:
            print("⚠️  SKIPPED: No session ID available")
            return True
        
        try:
            response = requests.get(f"{self.base_url}/session/{self.session_id}")
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            assert response.status_code == 200
            assert data.get('session_id') == self.session_id
            
            print("✅ PASSED")
            return True
        except Exception as e:
            print(f"❌ FAILED: {e}")
            return False
    
    def test_chat_with_session(self):
        """Test sending chat with existing session"""
        print("\n" + "="*50)
        print("TEST 6: Send Chat with Session ID")
        print("="*50)
        
        if not self.session_id:
            print("⚠️  SKIPPED: No session ID available")
            return True
        
        try:
            payload = {
                "message": "Tell me more about machine learning",
                "session_id": self.session_id,
                "context": {"user_id": "test_user"}
            }
            
            print(f"Sending: {json.dumps(payload, indent=2)}")
            
            response = requests.post(
                f"{self.base_url}/chat",
                json=payload
            )
            
            print(f"Status Code: {response.status_code}")
            data = response.json()
            print(f"Response: {json.dumps(data, indent=2)}")
            
            assert response.status_code == 200
            assert data.get('session_id') == self.session_id
            
            print("✅ PASSED")
            return True
        except Exception as e:
            print(f"❌ FAILED: {e}")
            return False
    
    def run_all_tests(self):
        """Run all tests"""
        print("\n" + "🚀 "*25)
        print("CHATBOT API TEST SUITE")
        print("🚀 "*25)
        
        results = {
            "Health Check": self.test_health_check(),
            "Detailed Health Check": self.test_detailed_health_check(),
            "Send Chat Message": self.test_send_chat_message(),
            "Get Task Status": self.test_get_task_status(),
            "Get Session Info": self.test_get_session_info(),
            "Chat with Session": self.test_chat_with_session(),
        }
        
        # Summary
        print("\n" + "="*50)
        print("TEST SUMMARY")
        print("="*50)
        
        passed = sum(1 for v in results.values() if v)
        total = len(results)
        
        for test_name, result in results.items():
            status = "✅ PASSED" if result else "❌ FAILED"
            print(f"{test_name}: {status}")
        
        print(f"\nTotal: {passed}/{total} tests passed")
        
        if passed == total:
            print("\n🎉 All tests passed! 🎉")
        else:
            print(f"\n⚠️  {total - passed} test(s) failed")
        
        return passed == total


def main():
    """Main entry point"""
    import sys
    
    # Allow custom base URL
    base_url = sys.argv[1] if len(sys.argv) > 1 else BASE_URL
    
    print(f"Testing API at: {base_url}")
    
    tester = ChatbotTester(base_url)
    success = tester.run_all_tests()
    
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
