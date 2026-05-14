FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY ["SmartHome.Worker.csproj", "./"]
RUN dotnet restore "SmartHome.Worker.csproj"

COPY . .
RUN dotnet publish "SmartHome.Worker.csproj" -c Release -o /app/publish /p:UseAppHost=false

FROM runtime AS final
WORKDIR /app
COPY --from=build /app/publish .

ENTRYPOINT ["dotnet", "SmartHome.Worker.dll"]