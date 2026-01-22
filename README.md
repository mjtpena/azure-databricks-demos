# Azure Databricks Integration Demos

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![Terraform](https://img.shields.io/badge/terraform-%3E%3D1.5.0-purple.svg)](https://www.terraform.io/)

A comprehensive collection of tutorials and best practices for integrating **Azure Databricks** with enterprise Azure services and Microsoft platforms. This open-source project demonstrates real-world integration patterns through hands-on notebooks and Infrastructure-as-Code examples.

## 🎯 Overview

> **New to Azure Databricks?** 👉 Start with our [Getting Started Guide](./docs/GETTING_STARTED.md) for a structured learning path!

Whether you're building data platforms, implementing AI/ML pipelines, or creating data-driven applications, this repository provides production-ready examples for:

- **Data Integration**: ADLS Gen2, Cosmos DB, Data Lake
- **AI/ML**: Azure OpenAI, Vector Search, Foundation Models
- **Data Governance**: Unity Catalog, Microsoft Purview
- **BI & Analytics**: Power BI, Microsoft Fabric, Synapse Link
- **Security**: Secrets management, Azure Key Vault integration

## 📋 Prerequisites

- Azure Subscription (with appropriate permissions)
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) installed and authenticated
- [Terraform](https://www.terraform.io/downloads.html) >= 1.5.0
- [Python](https://www.python.org/downloads/) 3.9 or higher
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) configured

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           Azure Databricks                                   │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │   Clusters  │  │  Notebooks  │  │ Unity       │  │  Vector     │        │
│  │             │  │             │  │ Catalog     │  │  Search     │        │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘        │
└────────┬────────────────┬────────────────┬────────────────┬─────────────────┘
         │                │                │                │
    ┌────▼────┐     ┌────▼────┐     ┌─────▼────┐     ┌─────▼─────┐
    │  ADLS   │     │ Cosmos  │     │  Azure   │     │  Azure    │
    │  Gen2   │     │   DB    │     │ KeyVault │     │  OpenAI   │
    └─────────┘     └─────────┘     └──────────┘     └───────────┘
         │                │                │                │
    ┌────▼────┐     ┌────▼────┐     ┌─────▼────┐     ┌─────▼─────┐
    │ Power   │     │ MS      │     │   MS     │     │   MS      │
    │   BI    │     │ Fabric  │     │ Purview  │     │ Foundry   │
    └─────────┘     └─────────┘     └──────────┘     └───────────┘
```

## 📁 Demo Structure

| Folder | Description |
|--------|-------------|
| [00-prerequisite-databricks](./00-prerequisite-databricks/) | Core Azure Databricks workspace setup |
| [01-adls-gen2-integration](./01-adls-gen2-integration/) | Azure Data Lake Storage Gen2 integration |
| [02-cosmosdb-nosql-integration](./02-cosmosdb-nosql-integration/) | Azure Cosmos DB for NoSQL integration |
| [03-secrets-management](./03-secrets-management/) | Databricks & Azure Key Vault secrets |
| [04-vector-search-index](./04-vector-search-index/) | Vector search index creation & querying |
| [05-powerbi-integration](./05-powerbi-integration/) | Power BI integration patterns |
| [06-unity-catalog-fabric-mirror](./06-unity-catalog-fabric-mirror/) | Unity Catalog mirroring in Microsoft Fabric |
| [07-chat-completion-model](./07-chat-completion-model/) | Chat completion model integration |
| [08-azure-openai-foundry](./08-azure-openai-foundry/) | Microsoft Foundry with Azure OpenAI |
| [09-unity-catalog-purview](./09-unity-catalog-purview/) | Unity Catalog in Microsoft Purview |
| [10-azure-data-factory](./10-azure-data-factory/) | Azure Data Factory orchestration |
| [11-fabric-mirroring](./11-fabric-mirroring/) | Microsoft Fabric mirroring scenarios |

## 🚀 Getting Started

### 1. Deploy the Prerequisite Databricks Workspace

```bash
cd 00-prerequisite-databricks
terraform init
terraform plan -out=tfplan
terraform apply tfplan
```

### 2. Configure Databricks CLI

```bash
databricks configure --token
# Enter your workspace URL and personal access token
```

### 3. Run Individual Demos

Navigate to each demo folder and follow the README instructions.

## 🔧 Configuration

Create a `terraform.tfvars` file in each demo folder:

```hcl
# Common variables
resource_group_name = "rg-databricks-demos"
location            = "australiaeast"
environment         = "demo"
tags = {
  Project     = "Databricks-Integration-Demos"
  Environment = "Demo"
  Owner       = "Your Name"
}
```

## 📝 Notes

- All demos are designed to be independent but share a common Databricks workspace
- Ensure you clean up resources after demos to avoid costs
- Some integrations require additional Azure AD permissions

## 🧹 Cleanup

To destroy all resources (run in reverse order):

```bash
for dir in 09 08 07 06 05 04 03 02 01 00; do
  cd ${dir}-*/terraform 2>/dev/null && terraform destroy -auto-approve && cd ../..
done
```

## 📚 Resources & References

- [Azure Databricks Documentation](https://learn.microsoft.com/azure/databricks/)
- [Databricks on Azure](https://docs.databricks.com/cloud/azure/)
- [Unity Catalog Overview](https://docs.databricks.com/data-governance/unity-catalog/)
- [Microsoft Fabric](https://learn.microsoft.com/fabric/)
- [Azure Cosmos DB](https://learn.microsoft.com/azure/cosmos-db/)
- [Azure Data Lake Storage Gen2](https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-introduction)

## 🤝 Contributing

We welcome contributions! Please follow these guidelines:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Contribution Guidelines

- Ensure no sensitive data (tokens, keys, credentials) is committed
- Follow the existing code style and structure
- Update documentation for new demos
- Test your changes before submitting a PR
- Add appropriate comments and docstrings

## 🛡️ Security

⚠️ **Important Security Notes:**

- Never commit Azure credentials, tokens, or keys
- Use Azure Key Vault for secrets management (see [03-secrets-management](./03-secrets-management/))
- Always use managed identities when possible
- Restrict resource access using RBAC and firewall rules
- Review Databricks security best practices before deployment

For security issues, please review our [SECURITY.md](./SECURITY.md) policy.

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](./LICENSE) file for details.

## 👥 Authors

- **Michael John Peña** - Initial work - [GitHub](https://github.com/mjtpena)

See also the list of [contributors](https://github.com/mjtpena/azure-databricks-demos/graphs/contributors) who participated in this project.

## 💬 Support & Community

- 📖 Check the [Discussions](https://github.com/mjtpena/azure-databricks-demos/discussions) tab for Q&A
- 🐛 Report bugs via [Issues](https://github.com/mjtpena/azure-databricks-demos/issues)
- ⭐ Star this repository if you find it helpful

## 📋 Roadmap

- [ ] Add Power BI Desktop integration examples
- [ ] Include Azure Synapse Studio integration
- [ ] Add Delta Lake optimization patterns
- [ ] Include machine learning notebooks
- [ ] Add cost optimization guidelines
- [ ] Expand disaster recovery scenarios

## ⚖️ Disclaimer

These demos are provided as-is for educational and demonstration purposes. Use them as reference implementations for your Azure Databricks integrations. Always review and test thoroughly in your environment before deploying to production.
