const { SQSClient, SendMessageCommand } = require("@aws-sdk/client-sqs");
const { SecretsManagerClient, GetSecretValueCommand } = require("@aws-sdk/client-secrets-manager");
const { Client } = require("pg");

const sqsClient = new SQSClient({});
const secretsManagerClient = new SecretsManagerClient({});

const MAX_DEBT_TO_INCOME_RATIO = 0.35;
const SALARIES_FOR_MANUAL_REVIEW = 5;
const APPROVED_STATUS_ID = 2;
const REJECTED_STATUS_ID = 3;
const MANUAL_REVIEW_STATUS_ID = 5;
const ACTIVE_LOAN_STATUS_ID = 2;

let dbClient;

const calculateMonthlyPayment = (principal, term, annualRate) => {
    if (annualRate === 0) return principal / term;
    const monthlyRate = annualRate / 1200;
    const ratePlusOne = monthlyRate + 1;
    const ratePlusOneToN = Math.pow(ratePlusOne, term);
    const numerator = monthlyRate * ratePlusOneToN;
    const denominator = ratePlusOneToN - 1;
    return principal * (numerator / denominator);
};

const generatePaymentPlan = (loan, loanType, monthlyPayment) => {
    const plan = [];
    const monthlyRate = loanType.interest_rate / 1200;
    let remainingBalance = parseFloat(loan.amount);
    let adjustedMonthlyPayment = monthlyPayment;

    for (let i = 1; i <= loan.term; i++) {
        const interestForMonth = remainingBalance * monthlyRate;
        let principalForMonth = adjustedMonthlyPayment - interestForMonth;

        if (i === loan.term) {
            principalForMonth = remainingBalance;
            adjustedMonthlyPayment = principalForMonth + interestForMonth;
        }
        remainingBalance -= principalForMonth;

        plan.push({
            installmentNumber: i,
            paymentAmount: adjustedMonthlyPayment.toFixed(2),
            principal: principalForMonth.toFixed(2),
            interest: interestForMonth.toFixed(2),
            remainingBalance: remainingBalance.toFixed(2)
        });
    }
    return plan;
};

exports.handler = async (event) => {
    for (const record of event.Records) {
        let applicationId; // Definir applicationId fuera del try para usarlo en el catch
        try {
            console.log("Processing message:", record.body);
            const messageBody = JSON.parse(record.body);
            applicationId = messageBody.applicationId;

            if (!applicationId) {
                console.error("Missing applicationId in message");
                continue;
            }

            if (!dbClient || dbClient._ending) { // Añadido para reconectar si es necesario
                console.log("Connecting to the database...");
                const secretValue = await secretsManagerClient.send(new GetSecretValueCommand({ SecretId: process.env.RDS_SECRET_ARN }));
                const secret = JSON.parse(secretValue.SecretString);
                dbClient = new Client({
                    host: process.env.DB_HOST,
                    database: process.env.DB_NAME,
                    user: secret.username,
                    password: secret.password,
                    port: 5432,
                });
                await dbClient.connect();
                console.log("Database connection established.");
            }

            const appRes = await dbClient.query('SELECT * FROM loan_application WHERE application_id = $1', [applicationId]);
            const loanApplication = appRes.rows[0];
            if (!loanApplication) throw new Error("Loan application " + applicationId + " not found.");

            const userRes = await dbClient.query('SELECT * FROM users WHERE identity_document = $1', [loanApplication.identity_document]);
            const user = userRes.rows[0];
            if (!user) throw new Error("User not found for document " + loanApplication.identity_document + ".");

            const activeLoansRes = await dbClient.query('SELECT * FROM loan_application WHERE identity_document = $1 AND state_id = $2', [user.identity_document, ACTIVE_LOAN_STATUS_ID]);
            let currentMonthlyDebt = 0;
            for (const activeLoan of activeLoansRes.rows) {
                const typeRes = await dbClient.query('SELECT interest_rate FROM loan_type WHERE loan_type_id = $1', [activeLoan.loan_type_id]);
                const loanType = typeRes.rows[0];
                currentMonthlyDebt += calculateMonthlyPayment(parseFloat(activeLoan.amount), activeLoan.term, parseFloat(loanType.interest_rate));
            }

            const maxDebtCapacity = parseFloat(user.base_salary) * MAX_DEBT_TO_INCOME_RATIO;
            const availableDebtCapacity = maxDebtCapacity - currentMonthlyDebt;

            const newLoanTypeRes = await dbClient.query('SELECT * FROM loan_type WHERE loan_type_id = $1', [loanApplication.loan_type_id]);
            const newLoanType = newLoanTypeRes.rows[0];
            const newLoanMonthlyPayment = calculateMonthlyPayment(parseFloat(loanApplication.amount), loanApplication.term, parseFloat(newLoanType.interest_rate));

            let finalDecision, newStateId;
            if (newLoanMonthlyPayment <= availableDebtCapacity) {
                if (parseFloat(loanApplication.amount) > parseFloat(user.base_salary) * SALARIES_FOR_MANUAL_REVIEW) {
                    finalDecision = "Manual Review";
                    newStateId = MANUAL_REVIEW_STATUS_ID;
                } else {
                    finalDecision = "Approved";
                    newStateId = APPROVED_STATUS_ID;
                }
            } else {
                finalDecision = "Rejected";
                newStateId = REJECTED_STATUS_ID;
            }

            console.log("Decision for application " + applicationId + ": " + finalDecision);

            await dbClient.query('UPDATE loan_application SET state_id = $1 WHERE application_id = $2', [newStateId, applicationId]);

            if (finalDecision === "Approved") {
                const paymentPlan = generatePaymentPlan(loanApplication, newLoanType, newLoanMonthlyPayment);
                const notificationMessage = {
                    type: "LOAN_APPROVED",
                    recipientEmail: user.email,
                    loanApplicationId: applicationId,
                    finalDecision,
                    newLoanMonthlyPayment: newLoanMonthlyPayment.toFixed(2),
                    paymentPlan
                };
                await sqsClient.send(new SendMessageCommand({
                    QueueUrl: process.env.NOTIFICATION_QUEUE_URL,
                    MessageBody: JSON.stringify(notificationMessage)
                }));
                console.log("Sent approval notification for application " + applicationId);
            }
        } catch (error) {
            console.error("Failed to process application " + (applicationId || "unknown") + ":", error);
            // Considerar no relanzar el error para evitar reintentos infinitos en datos malos
        }
    }
    // Opcional: cerrar la conexión si la lambda no se reutiliza mucho
    // if (dbClient) {
    //   await dbClient.end();
    //   dbClient = null;
    // }
    return { status: "ok" };
};
