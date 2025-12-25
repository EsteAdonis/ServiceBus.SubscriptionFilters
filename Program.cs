// This example was taken from 
// Set subscription filters (Azure Service Bus)
// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-filter-examples?WT.mc_id=Portal-Microsoft_Azure_ServiceBus

var serviceBusEndpoint = Environment.GetEnvironmentVariable("SERVICE_BUS_ENDPOINT");

await CreateTopicsAndSubscriptionsWithFilters.ExecuteCreateTopicsAndSubscriptionsWithFilters(serviceBusEndpoint!);

await SendingReceiving.RunSendingReceiving(serviceBusEndpoint!);