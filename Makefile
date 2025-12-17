CC=gcc
CFLAGS=-Wall -Wextra -O2

all: servidor cliente

servidor: servidor.c
	$(CC) $(CFLAGS) servidor.c -o servidor

cliente: cliente.c
	$(CC) $(CFLAGS) cliente.c -o cliente -lpthread

clean:
	rm -f servidor cliente