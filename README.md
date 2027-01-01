# mini-raft

Several servers keep identical copies of the same data and elect a leader. If the leader dies, the others
replace it in about half a second, and nothing that was confirmed is lost.

Written in plain Java, with no dependencies. It implements the Raft algorithm, from the paper
[In Search of an Understandable Consensus Algorithm](https://www.cs.princeton.edu/courses/archive/spring22/cos418/papers/raft.pdf)
by Diego Ongaro and John Ousterhout.

## Results

Three servers run in three processes on one Windows 11 laptop, and a client writes without stopping.
The leader's process is killed 10 times.

| | |
|---|---|
| Time without a leader | median 0.56 s, longest 0.82 s |
| Confirmed writes lost | 0 of 1,374 |
| Copies at the end | 3 identical |

## Try it

Needs Maven and JDK 21 or later.

```
mvn compile exec:java    # the demo above, about 1 minute
mvn test
```

To run a cluster by hand, start each of these in its own terminal:

```
java -cp target/classes dev.miniraft.Server 127.0.0.1:7101 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 data/1
java -cp target/classes dev.miniraft.Server 127.0.0.1:7102 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 data/2
java -cp target/classes dev.miniraft.Server 127.0.0.1:7103 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 data/3
```

Then write to one server and read from another:

```
curl -L -X PUT -d "Paris" http://127.0.0.1:7101/kv/city
curl -L http://127.0.0.1:7102/kv/city
curl http://127.0.0.1:7103/status
```

Stop the leader with Ctrl+C and read again.

## How it works

- **Election.** The leader says "I am here" every 50 ms. A server that hears nothing for 300 to 600 ms asks the
  others for their vote. With a majority, it becomes the leader.
- **Majority.** A write is confirmed once most servers have it on disk. Two majorities always share at least
  one server, so the next leader always has every confirmed write.
- **Everything is a log.** Each server applies the same commands in the same order, so the copies are identical.

| File | Role |
|---|---|
| [`RaftNode`](src/main/java/dev/miniraft/RaftNode.java) | The algorithm, with no threads, clock or network of its own |
| [`Journal`](src/main/java/dev/miniraft/Journal.java) | Saves votes and entries to disk |
| [`Server`](src/main/java/dev/miniraft/Server.java) | HTTP, time, and the key-value store |

## How it is tested

Bugs in this kind of program depend on rare timing. So the tests run **400 clusters in simulated time**, with lost,
late and repeated messages, split networks and crashes: about 6,000 elections in 10 seconds. The seed decides
everything, so any failure can be replayed exactly.

The simulation found a real bug. A server whose log was very different from the leader's never caught up: the
leader searched backwards one entry at a time, and every heartbeat started another search in parallel.

To check the tests themselves, I removed four safety rules one at a time. The simulation noticed three. The fourth
(figure 8 of the paper) almost never happens by chance, so it has [its own test](src/test/java/dev/miniraft/OldTermTest.java).

## Limits

- The log is never shortened, so it grows forever and a restart reads all of it.
- The list of servers is fixed.
- Messages are neither encrypted nor authenticated. Only use it on your own machine.
- If a write gets no answer in time, it may still happen later, and sending it again can apply it twice.
- A server that was cut off can force an unnecessary election when it comes back.
- All servers ran on one machine, so the results say nothing about real network delays or power cuts.
