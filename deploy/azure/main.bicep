// Azure deployment template for Chapter 93 (NOT VALIDATED: no az CLI or Bicep compiler was run in this project).
// Resources: Container Apps environment with control, data and processor apps; PostgreSQL Flexible Server
// with the vector extension allow-listed; Azure OpenAI with text-embedding-3-large (1536 dims) and a chat deployment.
// Feature flags are plain environment variables: FF_AZURE_EMBEDDINGS_ENABLED, FF_AZURE_CHAT_ENABLED.

@description('Short name used in resource names.')
param appName string = 'transit-events'

@description('Azure region.')
param location string = resourceGroup().location

@description('Container image for the backend (built from backend/Dockerfile).')
param backendImage string

@description('PostgreSQL administrator login.')
param pgAdminLogin string = 'transitadmin'

@secure()
@description('PostgreSQL administrator password. Store in Key Vault for real use.')
param pgAdminPassword string

@secure()
@description('Stream signing key (32+ characters). Store in Key Vault for real use.')
param streamSigningKey string

@description('Enable Azure embeddings (text-embedding-3-large).')
param ffAzureEmbeddingsEnabled bool = false

@description('Enable the Azure chat deployment for answers.')
param ffAzureChatEnabled bool = false

var uniq = uniqueString(resourceGroup().id)

resource pg 'Microsoft.DBforPostgreSQL/flexibleServers@2023-06-01-preview' = {
  name: '${appName}-pg-${uniq}'
  location: location
  sku: { name: 'Standard_B1ms', tier: 'Burstable' }
  properties: {
    version: '16'
    administratorLogin: pgAdminLogin
    administratorLoginPassword: pgAdminPassword
    storage: { storageSizeGB: 32 }
    backup: { backupRetentionDays: 7, geoRedundantBackup: 'Disabled' }
    highAvailability: { mode: 'Disabled' }
  }
}

// pgvector must be allow-listed before CREATE EXTENSION vector runs (migrate step).
resource pgExtensions 'Microsoft.DBforPostgreSQL/flexibleServers/configurations@2023-06-01-preview' = {
  parent: pg
  name: 'azure.extensions'
  properties: { value: 'VECTOR', source: 'user-override' }
}

resource openai 'Microsoft.CognitiveServices/accounts@2024-10-01' = {
  name: '${appName}-aoai-${uniq}'
  location: location
  kind: 'OpenAI'
  sku: { name: 'S0' }
  properties: { customSubDomainName: '${appName}-aoai-${uniq}', publicNetworkAccess: 'Enabled' }
}

resource embeddingDeployment 'Microsoft.CognitiveServices/accounts/deployments@2024-10-01' = {
  parent: openai
  name: 'text-embedding-3-large'
  sku: { name: 'Standard', capacity: 30 }
  properties: { model: { format: 'OpenAI', name: 'text-embedding-3-large', version: '1' } }
}

resource chatDeployment 'Microsoft.CognitiveServices/accounts/deployments@2024-10-01' = {
  parent: openai
  name: 'gpt-4o-mini'
  sku: { name: 'Standard', capacity: 10 }
  properties: { model: { format: 'OpenAI', name: 'gpt-4o-mini', version: '2024-07-18' } }
  dependsOn: [ embeddingDeployment ]
}

resource env 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: '${appName}-env'
  location: location
  properties: {}
}

var sharedEnv = [
  { name: 'ENVIRONMENT', value: 'production' }
  { name: 'DATABASE_URL', value: 'postgresql://${pgAdminLogin}:${pgAdminPassword}@${pg.properties.fullyQualifiedDomainName}:5432/transit_events?sslmode=require' }
  { name: 'STREAM_SIGNING_KEY', value: streamSigningKey }
  { name: 'EMBEDDING_MODEL_ID', value: ffAzureEmbeddingsEnabled ? 'text-embedding-3-large' : 'local-hash-1536' }
  { name: 'EMBEDDING_DIMENSIONS', value: '1536' }
  { name: 'FF_AZURE_EMBEDDINGS_ENABLED', value: string(ffAzureEmbeddingsEnabled) }
  { name: 'FF_AZURE_CHAT_ENABLED', value: string(ffAzureChatEnabled) }
  { name: 'AZURE_OPENAI_ENDPOINT', value: openai.properties.endpoint }
  { name: 'AZURE_OPENAI_API_KEY', value: openai.listKeys().key1 }
  { name: 'AZURE_EMBEDDING_DEPLOYMENT', value: 'text-embedding-3-large' }
  { name: 'AZURE_CHAT_DEPLOYMENT', value: 'gpt-4o-mini' }
]

resource control 'Microsoft.App/containerApps@2024-03-01' = {
  name: '${appName}-control'
  location: location
  properties: {
    managedEnvironmentId: env.id
    configuration: { ingress: { external: true, targetPort: 8001 } }
    template: {
      containers: [ {
        name: 'control'
        image: backendImage
        command: [ 'uvicorn', 'app.control_plane.api:app', '--host', '0.0.0.0', '--port', '8001' ]
        env: sharedEnv
      } ]
      scale: { minReplicas: 1, maxReplicas: 2 }
    }
  }
}

resource data 'Microsoft.App/containerApps@2024-03-01' = {
  name: '${appName}-data'
  location: location
  properties: {
    managedEnvironmentId: env.id
    configuration: { ingress: { external: true, targetPort: 8000 } }
    template: {
      containers: [ {
        name: 'data'
        image: backendImage
        command: [ 'uvicorn', 'app.data_plane.api:app', '--host', '0.0.0.0', '--port', '8000' ]
        env: sharedEnv
      } ]
      scale: { minReplicas: 1, maxReplicas: 3 }
    }
  }
}

resource processor 'Microsoft.App/containerApps@2024-03-01' = {
  name: '${appName}-processor'
  location: location
  properties: {
    managedEnvironmentId: env.id
    template: {
      containers: [ {
        name: 'processor'
        image: backendImage
        command: [ 'python', '-m', 'app.streaming.processor' ]
        env: sharedEnv
      } ]
      // One active projector at a time is enforced by a Postgres advisory lock; keep one replica.
      scale: { minReplicas: 1, maxReplicas: 1 }
    }
  }
}

output controlFqdn string = control.properties.configuration.ingress.fqdn
output dataFqdn string = data.properties.configuration.ingress.fqdn
