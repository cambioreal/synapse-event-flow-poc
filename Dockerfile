# Imagem oficial Node slim: pequena o suficiente para POC, mas com runtime completo.
FROM node:20-bookworm-slim

# Tudo da aplicacao fica em /app para paths previsiveis dentro do container.
WORKDIR /app

# Copia package.json antes do codigo para o Docker cachear `npm install` quando fontes mudam.
COPY package.json ./

# Instala apenas dependencias de runtime. Nao ha build frontend nem dependencias dev obrigatorias.
RUN npm install --omit=dev

# Backend Node comentado/didatico.
COPY src ./src

# UI estatica servida pelo Express.
COPY public ./public

# Ambiente production remove alguns warnings de desenvolvimento do ecossistema Node.
ENV NODE_ENV=production

# Porta interna documentada para Docker Compose publicar em 3100 no host.
EXPOSE 3100

# Start unico: o server tambem executa workers didaticos de outbox/inbox.
CMD ["npm", "start"]
