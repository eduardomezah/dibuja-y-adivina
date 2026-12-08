# Dibujá y Adiviná (versión web)

Juego de dibujar y adivinar con amigos. Cualquiera entra con el link desde el navegador, sin cuenta.

## Qué hay en la carpeta
- `server.js`: el servidor. Sirve la página y conecta a los jugadores de cada sala en vivo.
- `index.html`: el juego.
- `claude-shim.js`: conecta el juego con este servidor.
- `package.json`: lo que necesita para funcionar (Node 18 o más nuevo).

## Probarlo en tu computadora
1. Instalá Node.js desde nodejs.org.
2. En esta carpeta, abrí una terminal y escribí: `npm install` y después `npm start`.
3. Abrí http://localhost:3000 en el navegador.

## Subirlo a internet gratis (Render)
1. Creá una cuenta en github.com y un repositorio nuevo (por ejemplo `dibuja-y-adivina`).
2. En el repositorio, tocá "Add file" → "Upload files" y subí todo el contenido de esta carpeta (sin `node_modules`).
3. Creá una cuenta en render.com e iniciá sesión con GitHub.
4. Tocá "New" → "Web Service" y elegí el repositorio.
5. Completá: Build command `npm install`, Start command `npm start`, plan **Free**.
6. Tocá "Create Web Service". En unos minutos te da un link tipo `https://dibuja-y-adivina.onrender.com`. Ese es el link para compartir.

Notas del plan gratis de Render:
- Si nadie entra durante 15 minutos, el servidor se duerme y la primera vez tarda cerca de un minuto en abrir.
- La vitrina de mejores dibujos se borra cuando el servidor se reinicia. Para que quede guardada para siempre hace falta un plan pago con disco o una base de datos.
