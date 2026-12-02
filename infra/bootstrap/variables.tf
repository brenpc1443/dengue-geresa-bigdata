variable "region" {
  description = "Región de AWS. Todo el proyecto vive en us-east-1."
  type        = string
  default     = "us-east-1"
}

variable "proyecto" {
  description = "Prefijo de todos los recursos; los permisos de GitHub se limitan a este prefijo."
  type        = string
  default     = "dengue-geresa"
}

variable "vence" {
  description = "Fecha (AAAA-MM-DD) en que se destruye todo. Va como etiqueta en cada recurso."
  type        = string
  validation {
    condition     = can(regex("^\\d{4}-\\d{2}-\\d{2}$", var.vence))
    error_message = "Use el formato AAAA-MM-DD."
  }
}

variable "github_repo" {
  description = "Repositorio autorizado a asumir el rol (propietario/nombre)."
  type        = string
  default     = "brenpc1443/dengue-geresa-bigdata"
}

variable "github_sub_inmutable" {
  description = "Prefijo del sub de OIDC con ID numéricos (sub_claim_prefix de la API de GitHub); vacío si no aplica."
  type        = string
  default     = "repo:brenpc1443@117842524/dengue-geresa-bigdata@1414942824"
}

variable "ramas_permitidas" {
  description = "Ramas desde las que GitHub Actions puede asumir el rol."
  type        = list(string)
  default     = ["main"]
}

variable "correos" {
  description = "Correos que reciben las alertas de gasto (los cuatro integrantes)."
  type        = list(string)
  validation {
    condition     = length(var.correos) > 0
    error_message = "Indique al menos un correo."
  }
}

variable "tope_usd" {
  description = "Tope mensual en USD de la alerta de AWS Budgets."
  type        = string
  default     = "15"
}
