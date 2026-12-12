FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /build
RUN git init dev && git -C dev remote add origin https://github.com/Coflnet/HypixelSkyblock.git && git -C dev fetch --depth=1 origin 259bf8354fc8c9007264433a1214bacba8df9516 && git -C dev checkout --detach FETCH_HEAD
WORKDIR /build/sky
COPY SkyBazaar.csproj SkyBazaar.csproj
RUN dotnet restore
COPY . .
RUN dotnet test SkyBazaar.csproj
RUN dotnet publish SkyBazaar.csproj -c release -o /app

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app

COPY --from=build /app .
RUN mkdir -p ah/files

ENV ASPNETCORE_URLS=http://+:8000

# Apply the apt and glibc fixes until the runtime image includes them.
RUN apt-get update \
    && apt-get install -y --only-upgrade --no-install-recommends apt libapt-pkg6.0t64 libc6 libc-bin \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 10001 app-user
USER app-user

ENTRYPOINT ["dotnet", "SkyBazaar.dll", "--hostBuilder:reloadConfigOnChange=false"]

VOLUME /data
