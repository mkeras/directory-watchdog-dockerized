import paho.mqtt.client as mqtt
from . import config, logger
import json


def on_message(client: mqtt.Client, userdata, message):
    """Handle incoming MQTT messages"""
    try:
        # Attempt to decode payload
        try:
            payload_str = message.payload.decode('utf-8')
            # Try to parse as JSON for prettier logging
            try:
                payload_obj = json.loads(payload_str)
                logger.info(f"MQTT message received - Topic: {message.topic}, Payload: {json.dumps(payload_obj, indent=2)}")
            except json.JSONDecodeError:
                logger.info(f"MQTT message received - Topic: {message.topic}, Payload: {payload_str}")
        except UnicodeDecodeError:
            logger.info(f"MQTT message received - Topic: {message.topic}, Payload: {len(message.payload)} bytes (binary)")
        
        logger.debug(f"Message details - QoS: {message.qos}, Retain: {message.retain}, MID: {message.mid}")
        
    except Exception as e:
        logger.error(f"Error processing MQTT message: {e}, Topic: {message.topic}")


def on_connect(client: mqtt.Client, userdata, connect_flags, reason_code, properties):
    """Handle MQTT connection events"""
    if reason_code == 0:
        logger.info(f"MQTT connection successful - Reason code: {reason_code}")
        logger.debug(f"Connection flags: {connect_flags}, Properties: {properties}")
        
        # Subscribe to the watchdog topic
        try:
            subscription_topic = 'directory-watchdog/#'
            result, mid = client.subscribe(subscription_topic)
            
            if result == mqtt.MQTT_ERR_SUCCESS:
                logger.info(f"Successfully subscribed to topic: {subscription_topic} (MID: {mid})")
            else:
                logger.warning(f"Subscription failed - Topic: {subscription_topic}, Result code: {result}")
                
        except Exception as e:
            logger.error(f"Error subscribing to MQTT topic: {e}")
    else:
        logger.error(f"MQTT connection failed - Reason code: {reason_code}")


def on_disconnect(client: mqtt.Client, userdata, disconnect_flags, reason_code, properties):
    """Handle MQTT disconnection events"""
    if reason_code == 0:
        logger.info("MQTT client disconnected normally")
    else:
        logger.warning(f"MQTT client disconnected unexpectedly - Reason code: {reason_code}")
        logger.debug(f"Disconnect flags: {disconnect_flags}, Properties: {properties}")


def on_subscribe(client: mqtt.Client, userdata, mid, reason_code_list, properties):
    """Handle subscription acknowledgment"""
    for reason_code in reason_code_list:
        if reason_code < 128:
            logger.debug(f"Subscription successful - MID: {mid}, QoS granted: {reason_code}")
        else:
            logger.error(f"Subscription failed - MID: {mid}, Reason code: {reason_code}")


def on_publish(client: mqtt.Client, userdata, mid, reason_code, properties):
    """Handle publish acknowledgment"""
    logger.debug(f"Message published successfully - MID: {mid}")


def on_log(client: mqtt.Client, userdata, level, buf):
    """Handle MQTT client internal logging"""
    # Map MQTT log levels to Python logging levels
    mqtt_log_levels = {
        mqtt.MQTT_LOG_INFO: logger.info,
        mqtt.MQTT_LOG_NOTICE: logger.info,
        mqtt.MQTT_LOG_WARNING: logger.warning,
        mqtt.MQTT_LOG_ERR: logger.error,
        mqtt.MQTT_LOG_DEBUG: logger.debug
    }
    
    log_func = mqtt_log_levels.get(level, logger.debug)
    log_func(f"MQTT Client: {buf}")


def create_mqtt_client() -> mqtt.Client:
    """Create and configure MQTT client with logging"""
    logger.info("Creating MQTT client...")
    logger.debug(f"MQTT Configuration - Host: {config.MQTT_HOST}, Port: {config.MQTT_PORT}, "
                f"Client ID: {config.MQTT_CLIENT_ID}, TLS: {config.MQTT_USE_TLS}")
    
    try:
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=config.MQTT_CLIENT_ID,
            protocol=mqtt.MQTTv5
        )
        logger.debug("MQTT client instance created successfully")
        
        # Set authentication
        try:
            client.username_pw_set(config.MQTT_USER, config.MQTT_PASSWORD)
            logger.debug(f"MQTT authentication configured for user: {config.MQTT_USER}")
        except Exception as e:
            logger.error(f"Failed to set MQTT credentials: {e}")
            raise
        
        # Configure TLS if enabled
        if config.MQTT_USE_TLS:
            try:
                client.tls_set()
                logger.info("MQTT TLS encryption enabled")
            except Exception as e:
                logger.error(f"Failed to configure MQTT TLS: {e}")
                raise
        else:
            logger.debug("MQTT TLS encryption disabled")
        
        # Set connection parameters
        client.port = config.MQTT_PORT
        client.host = config.MQTT_HOST
        
        # Set up callbacks
        client.on_connect = on_connect
        client.on_message = on_message
        client.on_disconnect = on_disconnect
        client.on_subscribe = on_subscribe
        client.on_publish = on_publish
        # Uncomment the following line for detailed MQTT client logging
        # client.on_log = on_log
        
        logger.debug("MQTT client callbacks configured")
        
        # Attempt to connect
        try:
            logger.info(f"Connecting to MQTT broker at {config.MQTT_HOST}:{config.MQTT_PORT}...")
            result = client.connect(config.MQTT_HOST, config.MQTT_PORT, keepalive=60)
            
            if result == mqtt.MQTT_ERR_SUCCESS:
                logger.debug("MQTT connection initiated successfully")
            else:
                logger.error(f"MQTT connection initiation failed - Result code: {result}")
                raise ConnectionError(f"MQTT connection failed with code {result}")
                
        except Exception as e:
            logger.error(f"Failed to connect to MQTT broker: {e}")
            raise
        
        logger.info("MQTT client created and configured successfully")
        return client
        
    except Exception as e:
        logger.error(f"Failed to create MQTT client: {e}")
        raise