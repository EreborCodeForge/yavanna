module.exports = async function execute(payload) {
  const chunk = 'x'.repeat(1024);
  for (let i = 0; i < 512; i += 1) {
    process.stdout.write(chunk);
  }
  return { flooded: true, echo: payload };
};
