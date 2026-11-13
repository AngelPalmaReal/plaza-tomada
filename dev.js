// Servidor local para probar: sirve los archivos estáticos y el WebSocket de api/ws.js en el mismo puerto.
process.env.LOCAL_DEV='1';
const {default:server}=await import('./api/ws.js');
import fs from 'node:fs';import path from 'node:path';
const root=path.dirname(new URL(import.meta.url).pathname);
const types={'.html':'text/html; charset=utf-8','.json':'application/json','.js':'text/javascript'};
server.on('request',(req,res)=>{
  let f=decodeURIComponent(new URL(req.url,'http://x').pathname);if(f==='/')f='/index.html';
  const fp=path.join(root,path.normalize(f));
  if(!fp.startsWith(root)||!fs.existsSync(fp)||fs.statSync(fp).isDirectory()){res.writeHead(404);res.end();return}
  res.writeHead(200,{'content-type':types[path.extname(fp)]||'application/octet-stream'});fs.createReadStream(fp).pipe(res);
});
server.listen(+process.env.PORT||8787,'127.0.0.1',()=>console.log('local http://127.0.0.1:'+(process.env.PORT||8787)));
