CC = gcc
CFLAGS = -Wall -pthread

all: server worker client

server: src/server.c src/sched.c src/jobs.c src/proto.c src/journal.h src/net.h
	$(CC) $(CFLAGS) -o server src/server.c src/sched.c src/jobs.c src/proto.c

worker: src/worker.c src/proto.c src/net.h
	$(CC) $(CFLAGS) -o worker src/worker.c src/proto.c

client: src/client.c src/proto.c src/net.h
	$(CC) $(CFLAGS) -o client src/client.c src/proto.c

clean:
	rm -f server worker client

.PHONY: all clean
