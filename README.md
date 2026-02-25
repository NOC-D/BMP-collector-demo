# BMP collector demo

### Description
This is my demo example of a BGP monitoring system using the BMP protocol (RFC7854).

Stack:
- open source [pmacct project](https://github.com/pmacct/pmacct)
- kafka broker
- clickhouse database
- grafana visualazing tool

All system components are packaged in Docker containers and managed using Docker Compose.

### Installation

1. Clone repo:

    * cd ~ && git clone https://github.com/NOC-D/BMP-collector-demo.git*

2. Change dir to BMP-collector-demo:

    *cd BMP-collector-demo/*

3. Start containers:

    *chmod +x && ./start_compose.sh*

4. Check containers state:

    *sudo docker container ls*

    There must be UP state for all containers

5. Set up BMP on your router and connect it to your new brand collector

5. Login with default creds admin/admin to grafana instance

    *http://<*your host's IP address*>*

6. Navigate to BGP monitoring dashboard in Network folder and see the result)

### Some illustrations

![looking_glass](https://raw.githubusercontent.com/NOC-D/BMP-collector-demo/refs/heads/main/images/looking_glass.png)

![routing_changes](https://raw.githubusercontent.com/NOC-D/BMP-collector-demo/refs/heads/main/images/routing_changes.png)

### Details 

start_compose.sh is simple script that automate deployment process;

grafana folder contains yaml files which is used to provision dashboard and datasource in grafana;

clickhouse folder contains create.sh script which is used to automatically creation database scheme;

### License
MIT