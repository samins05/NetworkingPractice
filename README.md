# TCP over UDP

A Python implementation of a reliable transport protocol built on top of UDP, providing TCP-like best-effort delivery over a local connection. The protocol uses a **sliding window**, **sequence numbers**, **ACKs**, and **retransmissions** to ensure reliable packet delivery despite UDP's lack of built-in reliability.

## Features

- Reliable data transfer over UDP
- Sliding window protocol
- ACK-based packet confirmation
- Packet retransmissions on timeout
- Sequence numbering and ordered delivery

## Tech Stack

- Python
- UDP Sockets
