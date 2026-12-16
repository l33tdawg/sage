#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

static volatile sig_atomic_t running = 1;

static void stop_running(int signal_number) {
  (void)signal_number;
  running = 0;
}

int main(int argc, char **argv) {
  signal(SIGINT, stop_running);
  signal(SIGTERM, stop_running);
  if (argc > 1 && strcmp(argv[1], "spin") == 0) {
    volatile unsigned long counter = 0;
    while (running) {
      counter++;
    }
    return counter == 0;
  }
  const struct timespec delay = {.tv_sec = 0, .tv_nsec = 100000000L};
  while (running) {
    nanosleep(&delay, NULL);
  }
  return 0;
}
