FROM mcr.microsoft.com/dotnet/sdk:10.0.405@sha256:20ea3ff66cb468380b277c332b64cf816a385e44179a11f43fbd9385de4b0f60 AS build
WORKDIR /src
ARG PROJECT
COPY Marketplace.Contracts/*.csproj Marketplace.Contracts/
COPY ${PROJECT}/*.csproj ${PROJECT}/
RUN dotnet restore ${PROJECT}
COPY Marketplace.Contracts/ Marketplace.Contracts/
COPY ConnectionSettings.cs KafkaSettings.cs appsettings.json ./
COPY ${PROJECT}/ ${PROJECT}/
RUN dotnet publish ${PROJECT} --no-restore -c Release -o /out

FROM mcr.microsoft.com/dotnet/runtime:10.0.16@sha256:5248d1fe87c7a74753b99db96a1509850cd22329285e614a2b58a21956ab785d
WORKDIR /app
COPY --from=build /out .
USER $APP_UID
ENTRYPOINT ["dotnet"]
