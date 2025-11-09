"""
FusIT Kafka Streaming Pipeline
Real-time data ingestion and processing
"""

from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
import json
import time
import asyncio
from typing import Dict, Any
from datetime import datetime
import logging

# ============================================
# KAFKA CONFIGURATION
# ============================================

KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']

# Topic definitions
TOPICS = {
    'VIDEO_UPLOADS': 'fusit.video.uploads',
    'IMAGE_UPLOADS': 'fusit.image.uploads',
    'SEISMIC_DATA': 'fusit.seismic.data',
    'HUMINT_REPORTS': 'fusit.humint.reports',
    'AI_RESULTS': 'fusit.ai.results',
    'ALERTS': 'fusit.alerts',
    'SYSTEM_EVENTS': 'fusit.system.events'
}

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================
# KAFKA ADMIN - TOPIC CREATION
# ============================================

def create_topics():
    """
    Create all required Kafka topics
    """
    admin_client = KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id='fusit_admin'
    )

    topic_list = []
    for topic_name in TOPICS.values():
        topic = NewTopic(
            name=topic_name,
            num_partitions=3,
            replication_factor=1,
            topic_configs={
                'retention.ms': str(7 * 24 * 60 * 60 * 1000),  # 7 days
                'compression.type': 'gzip',
                'max.message.bytes': str(100 * 1024 * 1024)  # 100MB max
            }
        )
        topic_list.append(topic)

    try:
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        logger.info("✓ Topics created successfully")
    except Exception as e:
        logger.warning(f"Topics may already exist: {e}")

    admin_client.close()

# ============================================
# KAFKA PRODUCER
# ============================================

class FusITProducer:
    """
    Producer for sending data to Kafka topics
    Used by API endpoints to queue processing tasks
    """
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',  # Wait for all replicas
            retries=3,
            compression_type='gzip',
            max_request_size=104857600  # 100MB
        )

    def send_video_for_processing(self, file_path: str, metadata: Dict[str, Any]):
        """
        Queue video file for AI processing
        """
        message = {
            'job_id': f"video_{int(time.time())}",
            'file_path': file_path,
            'file_type': 'video',
            'metadata': metadata,
            'timestamp': datetime.utcnow().isoformat(),
            'status': 'queued'
        }

        future = self.producer.send(
            TOPICS['VIDEO_UPLOADS'],
            key=message['job_id'],
            value=message
        )

        # Wait for send confirmation
        record_metadata = future.get(timeout=10)
        
        logger.info(f"Video queued: {message['job_id']} to partition {record_metadata.partition}")
        return message['job_id']

    def send_image_for_processing(self, file_path: str, metadata: Dict[str, Any]):
        """
        Queue image file for AI processing
        """
        message = {
            'job_id': f"image_{int(time.time())}",
            'file_path': file_path,
            'file_type': 'image',
            'metadata': metadata,
            'timestamp': datetime.utcnow().isoformat(),
            'status': 'queued'
        }

        future = self.producer.send(
            TOPICS['IMAGE_UPLOADS'],
            key=message['job_id'],
            value=message
        )

        record_metadata = future.get(timeout=10)
        logger.info(f"Image queued: {message['job_id']}")
        return message['job_id']

    def send_seismic_data(self, data: Dict[str, Any]):
        """
        Stream seismic sensor data
        """
        message = {
            'sensor_id': data['sensor_id'],
            'magnitude': data['magnitude'],
            'frequency': data['frequency'],
            'coordinates': data['coordinates'],
            'timestamp': datetime.utcnow().isoformat(),
            'raw_data': data.get('raw_data', {})
        }

        self.producer.send(
            TOPICS['SEISMIC_DATA'],
            key=data['sensor_id'],
            value=message
        )
        
        logger.info(f"Seismic data sent from sensor: {data['sensor_id']}")

    def publish_alert(self, alert: Dict[str, Any]):
        """
        Publish new alert to alert topic
        Consumed by WebSocket service and notification system
        """
        message = {
            'alert_id': alert['id'],
            'type': alert['type'],
            'title': alert['title'],
            'location': alert['location'],
            'coordinates': alert['coordinates'],
            'confidence': alert['confidence'],
            'timestamp': datetime.utcnow().isoformat()
        }

        self.producer.send(
            TOPICS['ALERTS'],
            key=str(alert['id']),
            value=message
        )
        
        logger.info(f"Alert published: {alert['id']}")

    def close(self):
        """Close producer connection"""
        self.producer.close()

# ============================================
# KAFKA CONSUMER - VIDEO PROCESSING WORKER
# ============================================

class VideoProcessingWorker:
    """
    Consumer that processes video files using AI models
    """
    def __init__(self, model_inference):
        self.consumer = KafkaConsumer(
            TOPICS['VIDEO_UPLOADS'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='fusit_video_processors',
            max_poll_records=1  # Process one video at a time
        )
        
        self.model_inference = model_inference
        self.producer = FusITProducer()

    def process_video(self, message: Dict[str, Any]):
        """
        Process video file with anomaly detection model
        """
        job_id = message['job_id']
        file_path = message['file_path']
        
        logger.info(f"Processing video: {job_id}")
        
        try:
            # Run AI inference
            result = self.model_inference.detect_video_anomaly(file_path)
            
            # If anomaly detected, create alert
            if result['anomaly_detected']:
                alert_data = {
                    'id': int(time.time()),
                    'type': 'critical' if result['confidence'] > 90 else 'warning',
                    'title': f"Anomaly Detected: {result['category']}",
                    'description': f"AI confidence: {result['confidence']:.2f}%",
                    'location': message['metadata'].get('location', 'Unknown'),
                    'coordinates': message['metadata'].get('coordinates', {}),
                    'confidence': result['confidence'],
                    'threat_category': result['category'],
                    'source_id': message['metadata'].get('source_id', 'uploaded'),
                    'video_path': file_path,
                    'metadata': result
                }
                
                # Publish alert
                self.producer.publish_alert(alert_data)
                
                # TODO: Save to database
                logger.info(f"Alert created for {job_id}: {result['category']}")
            else:
                logger.info(f"No anomaly detected in {job_id}")
            
            # Publish result
            result_message = {
                'job_id': job_id,
                'status': 'completed',
                'result': result,
                'timestamp': datetime.utcnow().isoformat()
            }
            
            self.producer.producer.send(
                TOPICS['AI_RESULTS'],
                key=job_id,
                value=result_message
            )
            
        except Exception as e:
            logger.error(f"Error processing {job_id}: {e}")
            
            # Publish error
            error_message = {
                'job_id': job_id,
                'status': 'failed',
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }
            
            self.producer.producer.send(
                TOPICS['AI_RESULTS'],
                key=job_id,
                value=error_message
            )

    def run(self):
        """
        Main consumer loop
        """
        logger.info("Video processing worker started")
        
        try:
            for message in self.consumer:
                self.process_video(message.value)
        except KeyboardInterrupt:
            logger.info("Shutting down video processor")
        finally:
            self.consumer.close()
            self.producer.close()

# ============================================
# KAFKA CONSUMER - IMAGE PROCESSING WORKER
# ============================================

class ImageProcessingWorker:
    """
    Consumer that processes images using ResNet-18 classifier
    """
    def __init__(self, model_inference):
        self.consumer = KafkaConsumer(
            TOPICS['IMAGE_UPLOADS'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='fusit_image_processors',
            max_poll_records=10  # Process multiple images in batch
        )
        
        self.model_inference = model_inference
        self.producer = FusITProducer()

    def process_image(self, message: Dict[str, Any]):
        """
        Process image with soldier/threat classifier
        """
        job_id = message['job_id']
        file_path = message['file_path']
        
        logger.info(f"Processing image: {job_id}")
        
        try:
            # Run AI inference
            result = self.model_inference.classify_image(file_path)
            
            # If threat detected, create alert
            if result['is_threat'] and result['confidence'] > 70:
                alert_data = {
                    'id': int(time.time()),
                    'type': 'critical' if result['confidence'] > 85 else 'warning',
                    'title': "Potential Threat Detected",
                    'description': f"Threat classification confidence: {result['confidence']:.2f}%",
                    'location': message['metadata'].get('location', 'Unknown'),
                    'coordinates': message['metadata'].get('coordinates', {}),
                    'confidence': result['confidence'],
                    'threat_category': 'suspicious_movement',
                    'source_id': message['metadata'].get('source_id', 'uploaded'),
                    'image_path': file_path,
                    'metadata': result
                }
                
                self.producer.publish_alert(alert_data)
                logger.info(f"Threat alert created for {job_id}")
            
            # Publish result
            result_message = {
                'job_id': job_id,
                'status': 'completed',
                'result': result,
                'timestamp': datetime.utcnow().isoformat()
            }
            
            self.producer.producer.send(
                TOPICS['AI_RESULTS'],
                key=job_id,
                value=result_message
            )
            
        except Exception as e:
            logger.error(f"Error processing {job_id}: {e}")

    def run(self):
        """
        Main consumer loop
        """
        logger.info("Image processing worker started")
        
        try:
            for message in self.consumer:
                self.process_image(message.value)
        except KeyboardInterrupt:
            logger.info("Shutting down image processor")
        finally:
            self.consumer.close()
            self.producer.close()

# ============================================
# KAFKA CONSUMER - SEISMIC DATA ANALYZER
# ============================================

class SeismicDataAnalyzer:
    """
    Consumer that analyzes seismic sensor data for tunnel detection
    """
    def __init__(self):
        self.consumer = KafkaConsumer(
            TOPICS['SEISMIC_DATA'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='fusit_seismic_analyzers'
        )
        
        self.producer = FusITProducer()
        self.sensor_history = {}  # Store recent readings per sensor

    def analyze_seismic_pattern(self, data: Dict[str, Any]):
        """
        Analyze seismic patterns for artificial activity
        """
        sensor_id = data['sensor_id']
        magnitude = data['magnitude']
        frequency = data['frequency']
        
        # Store in history
        if sensor_id not in self.sensor_history:
            self.sensor_history[sensor_id] = []
        
        self.sensor_history[sensor_id].append({
            'magnitude': magnitude,
            'frequency': frequency,
            'timestamp': data['timestamp']
        })
        
        # Keep only last 100 readings
        self.sensor_history[sensor_id] = self.sensor_history[sensor_id][-100:]
        
        # Detect artificial patterns (simplified)
        # Real implementation would use ML model
        is_artificial = False
        confidence = 0.0
        
        if len(self.sensor_history[sensor_id]) >= 10:
            recent_magnitudes = [r['magnitude'] for r in self.sensor_history[sensor_id][-10:]]
            avg_magnitude = sum(recent_magnitudes) / len(recent_magnitudes)
            
            # Artificial activity often shows repetitive patterns
            if 2.0 < avg_magnitude < 4.0 and 15 < frequency < 30:
                is_artificial = True
                confidence = 75.0
                
                # Create alert
                alert_data = {
                    'id': int(time.time()),
                    'type': 'warning',
                    'title': "Suspicious Seismic Activity",
                    'description': f"Possible tunnel digging detected. Avg magnitude: {avg_magnitude:.2f}",
                    'location': f"Sensor {sensor_id}",
                    'coordinates': data['coordinates'],
                    'confidence': confidence,
                    'threat_category': 'tunnel_activity',
                    'source_id': sensor_id,
                    'metadata': {
                        'magnitude': magnitude,
                        'frequency': frequency,
                        'pattern': 'repetitive'
                    }
                }
                
                self.producer.publish_alert(alert_data)
                logger.info(f"Seismic alert created for sensor {sensor_id}")

    def run(self):
        """
        Main consumer loop
        """
        logger.info("Seismic data analyzer started")
        
        try:
            for message in self.consumer:
                self.analyze_seismic_pattern(message.value)
        except KeyboardInterrupt:
            logger.info("Shutting down seismic analyzer")
        finally:
            self.consumer.close()
            self.producer.close()

# ============================================
# KAFKA CONSUMER - ALERT BROADCASTER
# ============================================

class AlertBroadcaster:
    """
    Consumer that broadcasts alerts to WebSocket clients
    """
    def __init__(self, websocket_manager):
        self.consumer = KafkaConsumer(
            TOPICS['ALERTS'],
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='fusit_alert_broadcasters'
        )
        
        self.websocket_manager = websocket_manager

    async def run(self):
        """
        Broadcast alerts to connected WebSocket clients
        """
        logger.info("Alert broadcaster started")
        
        try:
            for message in self.consumer:
                alert = message.value
                
                # Broadcast to all connected clients
                await self.websocket_manager.broadcast({
                    'type': 'new_alert',
                    'data': alert
                })
                
                logger.info(f"Alert broadcast: {alert['alert_id']}")
        except KeyboardInterrupt:
            logger.info("Shutting down alert broadcaster")
        finally:
            self.consumer.close()

# ============================================
# MAIN WORKER SCRIPT
# ============================================

if __name__ == "__main__":
    import sys
    
    # Create topics first
    create_topics()
    
    # Determine which worker to run
    worker_type = sys.argv[1] if len(sys.argv) > 1 else 'all'
    
    if worker_type == 'video':
        from inference_pipeline import FusITInferencePipeline
        model = FusITInferencePipeline(
            video_model_path='models/ucf_crime_best.pth',
            image_model_path='models/resnet18_soldier_threat.pth'
        )
        worker = VideoProcessingWorker(model)
        worker.run()
        
    elif worker_type == 'image':
        from inference_pipeline import FusITInferencePipeline
        model = FusITInferencePipeline(
            video_model_path='models/ucf_crime_best.pth',
            image_model_path='models/resnet18_soldier_threat.pth'
        )
        worker = ImageProcessingWorker(model)
        worker.run()
        
    elif worker_type == 'seismic':
        worker = SeismicDataAnalyzer()
        worker.run()
        
    else:
        print("Usage: python kafka_pipeline.py [video|image|seismic]")
        print("Starting all workers...")
        
        # In production, run each worker in separate process/container
        import multiprocessing
        
        def run_video_worker():
            from inference_pipeline import FusITInferencePipeline
            model = FusITInferencePipeline(
                video_model_path='models/ucf_crime_best.pth',
                image_model_path='models/resnet18_soldier_threat.pth'
            )
            worker = VideoProcessingWorker(model)
            worker.run()
        
        def run_image_worker():
            from inference_pipeline import FusITInferencePipeline
            model = FusITInferencePipeline(
                video_model_path='models/ucf_crime_best.pth',
                image_model_path='models/resnet18_soldier_threat.pth'
            )
            worker = ImageProcessingWorker(model)
            worker.run()
        
        def run_seismic_worker():
            worker = SeismicDataAnalyzer()
            worker.run()
        
        # Start workers
        p1 = multiprocessing.Process(target=run_video_worker)
        p2 = multiprocessing.Process(target=run_image_worker)
        p3 = multiprocessing.Process(target=run_seismic_worker)
        
        p1.start()
        p2.start()
        p3.start()
        
        p1.join()
        p2.join()
        p3.join()
