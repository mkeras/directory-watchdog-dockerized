FROM python:3.13

WORKDIR /app

COPY ./requirements.txt /app/requirements.txt

RUN pip install --no-cache-dir -r requirements.txt

COPY ./directory_watchdog /app/directory_watchdog


CMD [ "python", "-m", "directory_watchdog" ]