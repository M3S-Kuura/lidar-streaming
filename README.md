# Welcome
This reposity holds code related to streaming Hesai OT128 Lidar through different networks.
It acts as a testing suite to measure benchmarks in a [lab environment](https://github.com/M3S-Kuura/streaming-lab).

## Usage

For testing the software you need either:
    - A hesai OT128 or other udp based lidar (gstreamer can move arbitrary udp packets).
    - or a recording of lidar traffic so that it can be replayed to local udp port of your PC. The problem of replaying traffic has been solved in the lab environment (see link) but it requires some amount of setup.

From these 2 options the live lidar is much more workable but there is no guarantee that it will work
with any other manufacturer/models of lidars.

After you have a way to push data to the udp port that the software is listening to (default: 2368, can be changed.)

Gstreamer components need to be installed on the machine running the scripts. Reference in this [link](https://gstreamer.freedesktop.org/documentation/installing/index.html?gi-language=python).

```bash
python3 main.py sender
python3 main.py receiver
```

This works only locally so if you want the sender/receiver positioned differently you need to give the addresses of the machines via commandline.

You can see all the options with:
```bash
python3 main.py {sender|receiver} -h
```

