module.exports = async function execute(payload) {
  return {
    processed: true,
    data: payload,
  };
};
