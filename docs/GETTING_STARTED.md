# 🚀 Getting Started Guide for Beginners

Welcome to the **Azure Databricks Integration Demos** repository! This guide will help you understand the project structure and get started with learning Azure Databricks integrations step by step.

## 📖 What is This Repository?

This is a **hands-on learning resource** that teaches you how to integrate Azure Databricks with various Azure services. Each folder contains:

- **Terraform code** - Infrastructure as Code to deploy Azure resources
- **Python notebooks** - Databricks notebooks demonstrating integrations
- **README files** - Detailed explanations and architecture diagrams

## 🎓 Learning Path

We recommend following the demos in order, as each builds on concepts from previous ones:

### Phase 1: Foundation (Start Here!)

| Demo | What You'll Learn | Time Estimate |
|------|-------------------|---------------|
| [00-prerequisite-databricks](../00-prerequisite-databricks/) | Deploy your first Databricks workspace using Terraform | 30 min |

### Phase 2: Data Integration

| Demo | What You'll Learn | Time Estimate |
|------|-------------------|---------------|
| [01-adls-gen2-integration](../01-adls-gen2-integration/) | Connect Databricks to Azure Data Lake Storage Gen2, implement medallion architecture | 45 min |
| [02-cosmosdb-nosql-integration](../02-cosmosdb-nosql-integration/) | Integrate with Azure Cosmos DB for NoSQL, learn about Synapse Link | 60 min |

### Phase 3: Security & Governance

| Demo | What You'll Learn | Time Estimate |
|------|-------------------|---------------|
| [03-secrets-management](../03-secrets-management/) | Manage secrets using Databricks Secret Scopes and Azure Key Vault | 30 min |
| [09-unity-catalog-purview](../09-unity-catalog-purview/) | Data governance with Unity Catalog and Microsoft Purview | 45 min |

### Phase 4: AI & Machine Learning

| Demo | What You'll Learn | Time Estimate |
|------|-------------------|---------------|
| [04-vector-search-index](../04-vector-search-index/) | Create vector search indexes for semantic search | 45 min |
| [07-chat-completion-model](../07-chat-completion-model/) | Deploy and use chat completion models | 30 min |
| [08-azure-openai-foundry](../08-azure-openai-foundry/) | Integrate with Azure OpenAI and AI Foundry | 45 min |

### Phase 5: Business Intelligence & Analytics

| Demo | What You'll Learn | Time Estimate |
|------|-------------------|---------------|
| [05-powerbi-integration](../05-powerbi-integration/) | Connect Power BI to Databricks for visualization | 45 min |
| [06-unity-catalog-fabric-mirror](../06-unity-catalog-fabric-mirror/) | Mirror Unity Catalog data in Microsoft Fabric | 30 min |

### Phase 6: Data Orchestration

| Demo | What You'll Learn | Time Estimate |
|------|-------------------|---------------|
| [10-azure-data-factory](../10-azure-data-factory/) | Orchestrate Databricks jobs with Azure Data Factory | 45 min |
| [11-fabric-mirroring](../11-fabric-mirroring/) | Advanced mirroring scenarios with Microsoft Fabric | 60 min |

## 🛠️ Prerequisites

Before you begin, make sure you have:

### Required Tools

1. **Azure Subscription** - [Create a free account](https://azure.microsoft.com/free/)
2. **Azure CLI** - [Installation guide](https://learn.microsoft.com/cli/azure/install-azure-cli)
3. **Terraform** (>= 1.5.0) - [Download](https://www.terraform.io/downloads.html)
4. **Git** - [Download](https://git-scm.com/downloads)
5. **VS Code** (recommended) - [Download](https://code.visualstudio.com/)

### Recommended VS Code Extensions

- Azure Terraform
- Python
- Databricks

### Azure Permissions Required

You'll need the following permissions in your Azure subscription:
- Contributor role on the subscription or resource group
- Ability to create service principals (for some demos)
- Azure Active Directory permissions (for Key Vault integrations)

## 🏁 Quick Start

### Step 1: Clone the Repository

```bash
git clone https://github.com/mjtpena/azure-databricks-demos.git
cd azure-databricks-demos
```

### Step 2: Authenticate with Azure

```bash
# Login to Azure
az login

# Set your subscription
az account set --subscription "Your-Subscription-Name"

# Verify
az account show
```

### Step 3: Create a Resource Group

```bash
# Create a resource group for your demos
az group create --name rg-databricks-demos --location australiaeast
```

### Step 4: Deploy the Databricks Workspace

```bash
cd 00-prerequisite-databricks
terraform init
terraform plan -out=tfplan
terraform apply tfplan
```

### Step 5: Access Your Workspace

After deployment, you'll see the workspace URL in the Terraform output. Open it in your browser and sign in with your Azure credentials.

## 📁 Project Structure Explained

```
azure-databricks-demos/
│
├── 00-prerequisite-databricks/     # Start here! Base workspace setup
│   ├── terraform/                  # Infrastructure code
│   │   ├── main.tf                 # Main Terraform configuration
│   │   ├── variables.tf            # Input variables
│   │   └── outputs.tf              # Output values
│   └── README.md                   # Documentation
│
├── 01-adls-gen2-integration/       # Data Lake integration
│   ├── terraform/                  # ADLS Gen2 infrastructure
│   ├── notebooks/                  # Python notebooks
│   │   ├── 01-setup-adls-connection.py
│   │   ├── 02-read-write-operations.py
│   │   └── 03-medallion-architecture.py
│   └── README.md
│
├── docs/                           # Additional documentation
│   └── GETTING_STARTED.md          # This file!
│
├── .gitignore                      # Files to exclude from Git
├── CONTRIBUTING.md                 # Contribution guidelines
├── LICENSE                         # MIT License
├── README.md                       # Main project README
└── SECURITY.md                     # Security policy
```

## 📝 Key Concepts to Understand

### What is Terraform?

Terraform is an **Infrastructure as Code (IaC)** tool that lets you define cloud resources in configuration files. Key commands:

- `terraform init` - Initialize the working directory
- `terraform plan` - Preview changes before applying
- `terraform apply` - Create/update resources
- `terraform destroy` - Delete resources

### What is a Databricks Notebook?

Databricks notebooks are interactive documents that combine:
- **Code cells** - Python, SQL, Scala, or R code
- **Markdown cells** - Documentation and explanations
- **Visualizations** - Charts and graphs

### What is Unity Catalog?

Unity Catalog is Databricks' unified governance solution for:
- Data access control
- Data lineage tracking
- Data discovery
- Cross-workspace data sharing

## 🧹 Cleaning Up Resources

To avoid unnecessary costs, destroy resources when you're done:

```bash
# Navigate to the demo folder
cd 01-adls-gen2-integration/terraform

# Destroy the resources
terraform destroy

# Confirm by typing 'yes' when prompted
```

**Important**: Destroy resources in reverse order (highest number first) to avoid dependency issues.

## ❓ Frequently Asked Questions

### Q: Why do I get "permission denied" errors?

**A:** Ensure you have the correct Azure permissions. Check with your Azure administrator if you're using a corporate subscription.

### Q: How much will these demos cost?

**A:** Costs vary by demo. Most use pay-as-you-go services. We recommend:
- Using the smallest cluster sizes
- Stopping clusters when not in use
- Destroying resources after each demo

### Q: Can I run these on my company's Azure subscription?

**A:** Yes, but check your organization's policies first. Some demos create service principals and network resources that may require approval.

### Q: Do I need to complete all demos?

**A:** No! Pick the demos relevant to your learning goals. Each demo is designed to be relatively independent.

## 📚 Additional Resources

- [Azure Databricks Documentation](https://learn.microsoft.com/azure/databricks/)
- [Databricks Academy (Free Courses)](https://www.databricks.com/learn)
- [Terraform Azure Provider Docs](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs)
- [Unity Catalog Overview](https://docs.databricks.com/data-governance/unity-catalog/)

## 🤝 Getting Help

- **Issues**: [Open an issue](https://github.com/mjtpena/azure-databricks-demos/issues)
- **Discussions**: [Join discussions](https://github.com/mjtpena/azure-databricks-demos/discussions)
- **Contributing**: See [CONTRIBUTING.md](../CONTRIBUTING.md)

---

**Happy Learning! 🎉**

If you find this repository helpful, please consider giving it a ⭐ on GitHub!
