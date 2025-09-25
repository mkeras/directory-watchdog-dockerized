from directory_watchdog import config
import time
from watchdog.observers import Observer
from watchdog.events import FileSystemEvent, FileSystemEventHandler
import queue
import threading
import json
import paho.mqtt.client as mqtt
import logging
import sys


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        # Uncomment the following line to also log to a file
        # logging.FileHandler('directory_watchdog.log')
    ]
)

logger = logging.getLogger(__name__)


from directory_watchdog import mqtt_connect


EVENT_QUEUE = queue.Queue()
RECENT_EVENTS = {}
LOCK = threading.Lock()


def millis() -> int:
    return int(time.time()*1000)


def fmt_path(path: str) -> str:
    if config.REMOVE_DIRECTORY_FROM_PATH and path.startswith(config.DIRECTORY):
        path = path[len(config.DIRECTORY):]
    return path.replace('\\', '/').lstrip('/')


class MyHandler(FileSystemEventHandler):
    def on_any_event(self, event: FileSystemEvent):
        if event.event_type in config.IGNORE_EVENT_TYPES:
            logger.debug(f"Event Ignored: {event.event_type} on {event.src_path}")
            return
        logger.debug(f"Raw event detected: {event.event_type} on {event.src_path}")
        
        with LOCK:
            now = millis()
            key = (event.event_type, event.src_path)
            # Only enqueue if event is new or old enough
            last_time = RECENT_EVENTS.get(key, 0)
            if now - last_time < config.DEBOUNCE_WINDOW_MS:
                logger.debug(f"Event debounced: {event.event_type} on {fmt_path(event.src_path)} "
                           f"(last seen {now - last_time}ms ago)")
                return
            
            RECENT_EVENTS[key] = now
            
            event_data = {
                'timestamp': now,
                'event_type': event.event_type,
                'src_path': fmt_path(event.src_path),
                'dest_path': fmt_path(event.dest_path) if event.dest_path else None,
                'is_dir': event.is_directory
            }
            
            EVENT_QUEUE.put(event_data)
            logger.debug(f"Event queued: {event.event_type} on {event_data['src_path']}")


def event_publisher_loop(
        mqtt_client: mqtt.Client,
        debounce_window_ms: int = config.DEBOUNCE_WINDOW_MS,
        topic_format: str = config.MQTT_TOPIC_FORMAT
):
    logger.info("Event publisher loop started")
    
    while True:
        try:
            event_data: dict = EVENT_QUEUE.get(timeout=1)
        except queue.Empty:
            logger.debug("Queue empty, continuing...")
            continue
        except Exception as e:
            logger.error(f"Error getting event from queue: {e}")
            continue

        try:
            topic = topic_format.format(event_type=event_data['event_type'], path=event_data['src_path']).strip('/')
            
            result = mqtt_client.publish(topic, payload=json.dumps(event_data))
            
            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                logger.info(f"Published event to MQTT - Topic: {topic}, Event: {event_data['event_type']} on {event_data['src_path']}")
            else:
                logger.warning(f"MQTT publish failed with code {result.rc} - Topic: {topic}")
                
        except Exception as e:
            logger.error(f"Error publishing event to MQTT: {e}, Event data: {event_data}")

        # Clean up old entries in RECENT_EVENTS to keep it small
        try:
            now = millis()
            with LOCK:
                keys_to_remove = [key for key, t in RECENT_EVENTS.items() if now - t > debounce_window_ms]
                if keys_to_remove:
                    logger.debug(f"Cleaning up {len(keys_to_remove)} old debounce entries")
                    for key in keys_to_remove:
                        del RECENT_EVENTS[key]
        except Exception as e:
            logger.error(f"Error cleaning up recent events: {e}")


def run():
    logger.info("=== Directory Watchdog Starting ===")
    logger.info(f"Monitoring directory: {config.DIRECTORY}")
    logger.info(f"Debounce window: {config.DEBOUNCE_WINDOW_MS}ms")
    logger.info(f"MQTT topic format: {config.MQTT_TOPIC_FORMAT}")
    logger.info(f"Remove directory from path: {config.REMOVE_DIRECTORY_FROM_PATH}")

    # Setup file system observer
    try:
        event_handler = MyHandler()
        observer = Observer()
        observer.schedule(event_handler, config.DIRECTORY, recursive=True)
        observer.start()
        logger.info(f"File system observer started, watching: {config.DIRECTORY}")
    except Exception as e:
        logger.error(f"Failed to start file system observer: {e}")
        return

    # Setup MQTT client
    try:
        client = mqtt_connect.create_mqtt_client()
        client.loop_start()
        logger.info("MQTT client connected and loop started")
    except Exception as e:
        logger.error(f"Failed to setup MQTT client: {e}")
        client.disconnect()
        observer.stop()
        observer.join()
        return

    try:
        logger.info("Starting event publisher loop...")
        event_publisher_loop(mqtt_client=client)
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt, shutting down...")
    except Exception as e:
        logger.error(f"Unexpected error in event publisher loop: {e}")
    finally:
        try:
            logger.info("Disconnecting MQTT client...")
            client.disconnect()
            logger.info("Stopping file system observer...")
            observer.stop()
            observer.join()
            logger.info("=== Directory Watchdog Stopped ===")
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")


# Convenience function to set logging level
def set_log_level(level_name: str):
    """Set logging level. Options: DEBUG, INFO, WARNING, ERROR"""
    level = getattr(logging, level_name.upper(), None)
    if level is not None:
        logger.setLevel(level)
        # Also set the root logger level to ensure all messages get through
        logging.getLogger().setLevel(level)
        logger.info(f"Log level set to {level_name.upper()}")
    else:
        logger.warning(f"Invalid log level: {level_name}")


# if __name__ == '__main__':
#     # Uncomment to enable debug logging
#     # set_log_level('DEBUG')
#     run()