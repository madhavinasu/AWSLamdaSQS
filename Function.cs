using Amazon.Lambda.Core;
using Amazon.Lambda.SQSEvents;
using System.Text.Json;
using static Amazon.Lambda.SQSEvents.SQSBatchResponse;


// Assembly attribute to enable the Lambda function's JSON input to be converted into a .NET class.
[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace AWSLambdaSQS;

public class Function
{
    /// <summary>
    /// Default constructor. This constructor is used by Lambda to construct the instance. When invoked in a Lambda environment
    /// the AWS credentials will come from the IAM role associated with the function and the AWS region will be set to the
    /// region the Lambda function is executed in.
    /// </summary>
    public Function()
    {

    }

    public record PaymentMessage(string PaymentId, decimal Amount, string Currency);

    /// <summary>
    /// This method is called for every Lambda invocation. This method takes in an SQS event object and can be used 
    /// to respond to SQS messages.
    /// </summary>
    /// <param name="evnt">The event for the Lambda function handler to process.</param>
    /// <param name="context">The ILambdaContext that provides methods for logging and describing the Lambda environment.</param>
    /// <returns></returns>
    public async Task<SQSBatchResponse> FunctionHandler(SQSEvent evnt, ILambdaContext context)
    {
        var batchItemFailures = new List<SQSBatchResponse.BatchItemFailure>();
        foreach (var message in evnt.Records)
        {
            try
            {

                var payment = JsonSerializer.Deserialize<PaymentMessage>(message.Body);
                context.Logger.LogInformation($"Processing payment: {payment?.PaymentId}");

                await ProcessMessageAsync(payment!);
            }
            catch (Exception ex)
            {
                context.Logger.LogError($"Error processing SQS event: {ex.Message}");
                // Return a batch response indicating failure for all messages
                // Mark this message as failed (won't delete from queue)
                batchItemFailures.Add(new SQSBatchResponse.BatchItemFailure
                {
                    ItemIdentifier = message.MessageId
                });
            }
        }
        return new SQSBatchResponse(batchItemFailures);

    }

    private async Task ProcessMessageAsync(PaymentMessage payment)
    {
       

        // TODO: Do interesting work based on the new message
        await Task.CompletedTask;
    }
}