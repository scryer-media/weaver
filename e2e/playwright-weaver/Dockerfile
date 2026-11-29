FROM mcr.microsoft.com/playwright:v1.65.1-noble@sha256:1507cbfc550a63a6b7396791ca4f00df17beb56342d2447b3f106c306f525579

WORKDIR /work
COPY package.json package-lock.json ./
RUN npm ci
COPY . .

ENV CI=1
CMD ["npm", "test"]
