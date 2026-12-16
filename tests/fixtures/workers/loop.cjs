module.exports = async function execute() {
  // Busy loop that ignores cooperative cancel — supervisor must hard-kill.
  for (;;) {
    // burn CPU
  }
};
