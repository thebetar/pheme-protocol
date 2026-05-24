# Introduction

This is another project in the collection of understanding certain protocols and how they work written in Go.
Previously I have written a messaging queue, compression library, hashing library (in C), encryption library (in C) and much more, check out my other public repositories for more info.

In this repository I will create a TCP like protocol that ensures packet delivery by sending a packet and awaiting an acknowledge message before sending the next packet, if not it will resend the packet.

The name of this repository comes from the Greek god "Pheme" which is the god of fame, renown and rumors. Since TCP what this protocol is based on is both very popular and also about making information know to the receiver I though the name fitting (https://en.wikipedia.org/wiki/Pheme).
