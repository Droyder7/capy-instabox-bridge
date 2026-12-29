// Only loaded by the subprocess test. No application config accepts custom network origins.
if(process.env.BRIDGE_TEST_PORT){
 const original=globalThis.fetch;
 globalThis.fetch=(input,opts)=>{
   const url=new URL(input);
   if(url.protocol!=='https:'||!['api.capy.ai','api.instabox.sh'].includes(url.hostname))throw Error('unexpected_origin');
   const port=Number(process.env.BRIDGE_TEST_PORT);if(!Number.isInteger(port)||port<1||port>65535)throw Error('invalid_port');
   return original('http://127.0.0.1:'+port+url.pathname+url.search,opts);
 };
}
