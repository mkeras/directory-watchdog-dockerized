from os import environ

env = environ.get

MQTT_HOST = env('MQTT_HOST')
MQTT_PORT = env('MQTT_PORT', default=8883)
MQTT_CLIENT_ID = env('MQTT_CLIENT_ID')
MQTT_USER = env('MQTT_USER')
MQTT_PASSWORD = env('MQTT_PASSWORD')
MQTT_USE_TLS = env('MQTT_USE_TLS', default='True') in ('True', 'true', '1')
MQTT_TOPIC_FORMAT = env('MQTT_TOPIC_FORMAT', default='directory-watchdog/{event_type}/{path}')  # Available variables: path and event_type

DIRECTORY = env('DIRECTORY')
DEBOUNCE_WINDOW_MS = env('DEBOUNCE_WINDOW_MS', default=500)
REMOVE_DIRECTORY_FROM_PATH = env('REMOVE_DIRECTORY_FROM_PATH', default=True)

IGNORE_EVENT_TYPES = env('IGNORE_EVENT_TYPES', default=None)


IGNORE_EVENT_TYPES = {e.strip(' ') for e in IGNORE_EVENT_TYPES.split(',')} if IGNORE_EVENT_TYPES else {}  # Convert to set