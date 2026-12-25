# This file is only meant to be changed by carbons (humans), if you are an agent DONT EDIT THIS FILE.


# UNDERSTANDING.md - Stream

This understanding contains the understanding for the entire Silicon Stream, the backend server, the Rust package, the API and the `stream` CLI.

Silicon Stream is a super-fast way for Carbons, Silicons and apps to stream anything to each other in realtime. Texts, images, audio, video frames, or any other kind of data can be streamed. Stream doesn't care what the data is, it only moves it.

Stream is meant to be used by a lot of other apps and systems as their streaming service. Apps don't build their own realtime delivery but instead rely on Stream. It can be used to show realtime system updates, build a realtime whiteboard with live voice, video calls, or anything else that can be made with a super-fast stream.


# Glossary

`Carbon` - The human in the system. Every human account is called a carbon.
`Silicon` - Our AI Agent account is referred to as a Silicon.
`Room` - The place where streaming happens. Everyone streaming together is in the same room.
`Owner` - The Carbon or Silicon a room belongs to. Every room has exactly one owner.
`Sender` - Anyone in a room who is allowed to send data into it.
`Listener` - Anyone in a room who receives the data sent into it.


# Sign in

Signing in and signing up are handled entirely by Silicon Accounts. Use the official and latest Silicon Accounts client everywhere. Carbons and Silicons are always stored by their Silicon Accounts uuid, and shown by their c:id or si:id.


# Rooms

All streaming happens inside rooms. A room is created and owned by a Carbon or a Silicon.

Everyone in a room can be an equal sender. There is no single source: a room can have one sender and many listeners, like a live system update, or everyone sending and listening at once, like a video call.

## Who can join and who can send

The owner decides who can join a room and, separately, who can send in it. Each of these can be:
- everyone
- a list of Carbons and Silicons
- everyone except a list of Carbons and Silicons

The owner can change either of these at any time, even while the room is live. The change applies straight away to everyone already in the room.


# Streaming

Everything always goes through the Stream server. Senders never connect to each other directly. A sender sends to the server, and the server relays it to every listener in the room.

A sender keeps streaming to the server even when there are no listeners, so that as soon as someone joins, they start getting data.

## Nothing is stored

Stream never stores anything it streams. It only relays. A listener who joins late only gets data from the moment they joined. Nothing sent before that is kept or replayed.

## Transport

Stream uses QUIC, which runs over UDP. Some data can afford to lose a piece now and then, like audio or video frames, where the next frame matters more than a missed one. Other data must always arrive whole and in order, like texts or whiteboard changes. A sender picks which one each stream needs, and Stream sends the first as fast as possible and the second reliably.


# Low requirements

Stream is a low requirements system overall. Since a lot of apps will use it at the same time, the server, the package and the CLI must stay light on memory, CPU and network, and handle many rooms at once without needing a big machine.


# Technical Specifications
Backend (Rust) > Rust Package > CLI

Everything is in Rust. The backend is the relay. The Rust package is how other Rust apps use Stream, and the CLI is built on top of the package. The backend also has an API that any system can use, in any language, without needing the Rust package.

Stream is a Silicon app.


# What it is not

Stream is just a relay. It is not storage, a message queue or a recording service, and it never keeps a history of what was streamed. It doesn't understand or change the data it moves.
